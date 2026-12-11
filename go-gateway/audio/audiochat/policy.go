// Package audiochat provides isolated non-streaming Step Plan audio-in,
// text-out validation and billing evidence. It does not register a route.
package audiochat

import (
    "bytes"
    "encoding/base64"
    "encoding/json"
    "math"
    "regexp"
    "strconv"

    "github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
    Model = "stepaudio-2.5-chat"
    StepPlanPath = "/step_plan/v1/chat/completions"
    MaxHold = 200_000
    MaxBodyBytes = 16 << 20
    MaxBase64Bytes = 4_000_000
    maxLimit = 1_000_000_000_000
    maxCount = 1<<31-1
)

type FieldError string
func (e FieldError) Error() string { return string(e) }

// Request.Wire contains the member payload and must not be logged.
type Request struct {
    Wire []byte
    Hold, OutputLimit, AudioTokens int64
    AudioBase64Bytes int
}

// CheckMember belongs after validation and before any hold or upstream
// dispatch. No roster (including a nil map) authorizes nobody.
func CheckMember(id string, roster map[string]struct{}) error {
    if _, ok := roster[id]; !ok || id == "" {
        return FieldError("audio_member_not_enabled")
    }
    return nil
}

var fnName = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")
var digits = regexp.MustCompile("^(0|[1-9][0-9]*)$")
type obj = map[string]json.RawMessage

func getObj(raw []byte) (v obj, ok bool) {
    ok = json.Unmarshal(raw, &v) == nil && v != nil
    return
}
func str(raw []byte) (v string, ok bool) {
    raw = bytes.TrimSpace(raw)
    ok = len(raw)>0 && raw[0]=='"' && json.Unmarshal(raw,&v)==nil
    return
}
func arr(raw []byte) (v []json.RawMessage, ok bool) {
    raw = bytes.TrimSpace(raw)
    ok = len(raw)>0 && raw[0]=='[' && json.Unmarshal(raw,&v)==nil
    return
}
func num(raw []byte, max int64) (int64,bool) {
    if !digits.Match(raw) { return 0,false }
    n,err:=strconv.ParseInt(string(raw),10,64)
    return n,err==nil&&n<=max
}

// Prepare follows pinned Python's pre-forward hold: count ASCII compact
// JSON excluding audio Base64, add conservative measured audio tokens and
// message/tool overhead, and apply the 200k cap to the hold only.
func Prepare(raw []byte) (Request,error) {
    var out Request
    if len(raw)==0 { return out,FieldError("body_required") }
    if len(raw)>MaxBodyBytes { return out,FieldError("body_too_large") }
    wire,err:=chat.CanonicalPythonObject(raw)
    if err!=nil { return out,FieldError("invalid_json") }
    body,_:=getObj(wire)
    model,_:=str(body["model"])
    if model!=Model { return out,FieldError("unsupported_model") }
    messages,ok:=arr(body["messages"])
    if !ok||len(messages)==0 { return out,FieldError("invalid_messages") }
    records:=make([]obj,0,len(messages))
    for _,v:=range messages {
        m,ok:=getObj(v); _,roleOK:=str(m["role"])
        if !ok||!roleOK { return out,FieldError("invalid_messages") }
        records=append(records,m)
    }
    stream,has:=body["stream"]
    if has&&string(stream)!="false"&&string(stream)!="true" { return out,FieldError("invalid_stream_option") }
    var opts obj
    if v,has:=body["stream_options"]; has {
        opts,ok=getObj(v); if !ok { return out,FieldError("invalid_stream_option") }
    }
    nt:=0
    if v,has:=body["tools"];has {
        tools,ok:=arr(v);if !ok { return out,FieldError("invalid_tools") }
        nt=len(tools)
        for _,v:=range tools {
            o,_:=getObj(v);ty,_:=str(o["type"]);fun,_:=getObj(o["function"]);name,_:=str(fun["name"])
            if ty!="function"||!fnName.MatchString(name) { return out,FieldError("invalid_tools") }
        }
    }
    cap,plain:=body["max_tokens"];alternate,alias:=body["max_completion_tokens"]
    if plain&&alias { return out,FieldError("conflicting_output_limits") }
    if alias {cap=alternate}
    limit,valid:=num(cap,maxLimit)
    // Explicit null can bypass the intended bound in the pinned Python
    // code. This isolated candidate deliberately rejects that case.
    if (plain||alias)&&(!valid||limit==0) { return out,FieldError("invalid_output_limit") }
    if n,has:=body["n"];has&&string(n)!="1" { return out,FieldError("n_must_be_1") }
    if string(stream)=="true" { return out,FieldError("audio_stream_unsupported") }
    if _,has:=body["audio"];has { return out,FieldError("audio_output_unsupported") }
    if m,has:=body["modalities"];has&&string(m)!="null" {
        mods,ok:=arr(m);if !ok||len(mods)!=1||string(mods[0])!="\"text\"" { return out,FieldError("audio_output_unsupported") }
    }
    if !plain&&!alias { return out,FieldError("audio_output_limit_required") }
    if u,has:=opts["include_usage"];has&&string(u)!="true"&&string(u)!="false" { return out,FieldError("invalid_stream_option") }

    var audio []obj
    for _,m:=range records {
        list,_:=arr(m["content"])
        for _,raw:=range list {
            part,ok:=getObj(raw);ty,typed:=str(part["type"])
            if !ok||!typed { return out,FieldError("invalid_content_part") }
            switch ty {
            case "text":
            case "input_audio": audio=append(audio,part)
            case "image_url","video_url": return out,FieldError("media_model_unsupported")
            default: return out,FieldError("unpriced_content_type")
            }
        }
    }
    tokens,total,err:=audioParts(audio)
    if err!=nil { return out,err }
    if alias {
        delete(body,"max_completion_tokens"); body["max_tokens"]=cap
        normalized,err:=json.Marshal(body)
        if err!=nil { return out,FieldError("invalid_json") }
        wire,err=chat.CanonicalPythonObject(normalized)
        if err!=nil||wire==nil { return out,FieldError("invalid_json") }
    }
    input:=int64(len(wire)-total)+tokens+64+16*int64(len(messages)+nt)
    return Request{Wire:wire,Hold:min(int64(MaxHold),max(int64(1),input*13+limit*32)),
        OutputLimit:limit,AudioTokens:tokens,AudioBase64Bytes:total},nil
}

var mpeg1BR=[...]int{0,32,40,48,56,64,80,96,112,128,160,192,224,256,320,0}
var mpeg2BR=[...]int{0,8,16,24,32,40,48,56,64,80,96,112,128,144,160,0}
var rates=[4][3]int{{11025,12000,8000},{},{22050,24000,16000},{44100,48000,32000}}

func frameAt(b []byte,pos int) (n,samples,rate int) {
    if pos+4>len(b)||b[pos]!=0xff||b[pos+1]&0xe0!=0xe0 { return }
    v:=(b[pos+1]>>3)&3
    l:=(b[pos+1]>>1)&3
    i,j,pad:=b[pos+2]>>4,(b[pos+2]>>2)&3,int((b[pos+2]>>1)&1)
    if v==1||l!=1||i==0||i==15||j==3 { return }
    rate=rates[v][j]
    k,br:=72,mpeg2BR[i]
    if v==3 {k,br=144,mpeg1BR[i]}
    n=k*br*1000/rate+pad
    if n<=0||n>len(b)-pos {return 0,0,0}
    return n,8*k,rate
}

// Duration matches pinned Layer III frame walking, including ID3 and resync.
// Like Python this uses the first sample rate, not a decoded PCM duration.
func Duration(b []byte) (float64,bool) {
    pos:=0
    if len(b)>=10&&bytes.HasPrefix(b,[]byte("ID3")) {
        n:=int(b[6]&127)<<21|int(b[7]&127)<<14|int(b[8]&127)<<7|int(b[9]&127)
        pos=min(10+n,len(b))
    }
    var samples int64
    rate:=0
    for pos+4<=len(b) {
        n,count,sr:=frameAt(b,pos)
        if n==0 {
            skip:=bytes.IndexByte(b[pos+1:],0xff)
            if skip<0||skip+1>4096 {break}
            pos+=skip+1
            continue
        }
        if rate==0 {rate=sr}
        samples+=int64(count)
        pos+=n
    }
    if rate==0 {return 0,false}
    return float64(samples)/float64(rate),true
}

func audioParts(parts []obj) (int64,int,error) {
    var duration float64
    var tokens int64
    size:=0
    for _,p:=range parts {
        a,ok:=getObj(p["input_audio"])
        if !ok {return 0,0,FieldError("invalid_audio")}
        f,_:=str(a["format"])
        if f!="mp3" {return 0,0,FieldError("audio_format_unsupported")}
        s,ok:=str(a["data"])
        if !ok||s=="" {return 0,0,FieldError("invalid_audio")}
        if len(s)>MaxBase64Bytes-size {return 0,0,FieldError("audio_too_large")}
        // Go otherwise accepts CR and LF in Base64, unlike validate=True.
        if bytes.ContainsAny([]byte(s),"\r\n") {return 0,0,FieldError("invalid_audio")}
        blob,err:=base64.StdEncoding.DecodeString(s)
        if err!=nil {return 0,0,FieldError("invalid_audio")}
        d,ok:=Duration(blob)
        if !ok {return 0,0,FieldError("invalid_audio")}
        duration+=d
        if duration>60 {return 0,0,FieldError("audio_too_long")}
        size+=len(s)
        tokens+=int64(math.Ceil(d*50))
    }
    return tokens,size,nil
}

// Usage preserves an absent cached counter as nil, never as an observed 0.
type Usage struct {
    Input,Output int64
    Cached *int64
}

// ObserveComplete expects a bounded whole entity after transport framing.
// Callers persist the approved charge once before downstream success; this
// module never retries, dispatches, modifies a ledger or opens a real route.
func ObserveComplete(raw []byte) (Usage,int64,bool) {
    if len(raw)>MaxBodyBytes {return Usage{},0,false}
    reply,ok:=getObj(raw)
    if !ok {return Usage{},0,false}
    model,_:=str(reply["model"])
    if model!=Model {return Usage{},0,false}
    if e,has:=reply["error"];has&&string(e)!="null" {return Usage{},0,false}
    u,ok:=getObj(reply["usage"])
    if !ok {return Usage{},0,false}
    in,a:=num(u["prompt_tokens"],maxCount);out,b:=num(u["completion_tokens"],maxCount);total,c:=num(u["total_tokens"],maxCount)
    if !a||!b||!c||in+out!=total {return Usage{},0,false}
    usage:=Usage{Input:in,Output:out}
    nested,_:=getObj(u["prompt_tokens_details"])
    hit:=int64(0)
    for _,v:=range [][]byte{nested["cached_tokens"],u["cached_tokens"]} {
        if len(v)==0||string(v)=="null" {continue}
        n,ok:=num(v,maxCount)
        if !ok||n>in||(usage.Cached!=nil&&n!=hit) {return Usage{},0,false}
        hit=n
        usage.Cached=&hit
    }
    if in!=0&&usage.Cached==nil {return usage,0,false}
    return usage,13*(in-hit)+3*hit+32*out,true
}
