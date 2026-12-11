package audiochat

import (
    "bytes"
    "encoding/base64"
    "encoding/json"
    "strings"
    "testing"
)

func clip(count int) []byte {
    // 64 kbps MPEG2 Layer III at 16 kHz: 288 bytes and 36 ms each.
    frame:=make([]byte,288)
    copy(frame,[]byte{0xff,0xf3,0x88,0})
    return bytes.Repeat(frame,count)
}

func payload(t *testing.T, encoded, format string, opts map[string]any) []byte {
    t.Helper()
    o:=map[string]any{"model":Model,"messages":[]any{
        map[string]any{"role":"user","content":[]any{
            map[string]any{"type":"text","text":"ok"},
            map[string]any{"type":"input_audio","input_audio":map[string]any{
                "data":encoded,"format":format,
            }},
        }},
    }}
    for k,v:=range opts {o[k]=v}
    raw,err:=json.Marshal(o)
    if err!=nil {t.Fatal(err)}
    return raw
}

func TestAudioChatDurationAndNormalizedHold(t *testing.T) {
    f:=clip(1)
    tag:=append([]byte("ID3"),0,0,0,0,0,0,4)
    tag=append(tag,0xff,1,2,3)
    original:=append(append(append(tag,f...),1,2,3),f...)
    if d,ok:=Duration(original);!ok||d!=.072 {t.Fatalf("ID3/resync d=%g ok=%t",d,ok)}
    if _,ok:=Duration(f[:len(f)-1]);ok {t.Fatal("truncated frame accepted")}
    enc:=base64.StdEncoding.EncodeToString(f)
    raw:=payload(t,enc,"mp3",map[string]any{"max_tokens":32})
    got,err:=Prepare(raw)
    want:=int64(len(raw)-len(enc)+64+16+2)*13+32*32
    if err!=nil||got.Hold!=want||got.AudioTokens!=2||got.AudioBase64Bytes!=len(enc) {t.Fatalf("hold=%d want=%d err=%v",got.Hold,want,err)}
    alias,err:=Prepare(payload(t,enc,"mp3",map[string]any{"max_completion_tokens":32}))
    if err!=nil||alias.Hold!=got.Hold||!bytes.Equal(alias.Wire,got.Wire) {t.Fatalf("alias=%d err=%v",alias.Hold,err)}
    capped,err:=Prepare(payload(t,enc,"mp3",map[string]any{"max_tokens":int64(1000000000000)}))
    if err!=nil||capped.Hold!=MaxHold||capped.OutputLimit!=1000000000000 {t.Fatalf("capped=%d err=%v",capped.Hold,err)}
    for _,k:=range []int{1666,1667} {
        _,err:=Prepare(payload(t,base64.StdEncoding.EncodeToString(clip(k)),"mp3",map[string]any{"max_tokens":1}))
        if k==1666&&err!=nil||k==1667&&err!=FieldError("audio_too_long") {t.Fatalf("frame count=%d err=%v",k,err)}
    }
}

func TestAudioChatAdmissionRejectCases(t *testing.T) {
    good:=base64.StdEncoding.EncodeToString(clip(1))
    cap:=map[string]any{"max_tokens":32}
    for _,tc:=range []struct{
        enc,format,reason string
        opts map[string]any
    }{
        {good,"mp3","audio_output_limit_required",nil},
        {good,"mp3","invalid_output_limit",map[string]any{"max_tokens":nil}},
        {good,"mp3","invalid_output_limit",map[string]any{"max_tokens":json.Number("1.0")}},
        {good,"mp3","conflicting_output_limits",map[string]any{"max_tokens":1,"max_completion_tokens":2}},
        {good,"mp3","audio_stream_unsupported",map[string]any{"max_tokens":1,"stream":true}},
        {good,"mp3","audio_output_unsupported",map[string]any{"max_tokens":1,"modalities":[]string{"audio"}}},
        {good,"mp3","audio_output_unsupported",map[string]any{"max_tokens":1,"audio":nil}},
        {good,"wav","audio_format_unsupported",cap},
        {good[:4]+"\n"+good[4:],"mp3","invalid_audio",cap},
        {"AA","mp3","invalid_audio",cap},
        {"AAAA","mp3","invalid_audio",cap},
        {strings.Repeat("A",MaxBase64Bytes+1),"mp3","audio_too_large",cap},
    }{
        _,err:=Prepare(payload(t,tc.enc,tc.format,tc.opts))
        if err!=FieldError(tc.reason) {t.Fatalf("want=%s got=%v",tc.reason,err)}
    }
    if CheckMember("member",nil)==nil||CheckMember("member",map[string]struct{}{"member":{}})!=nil {
        t.Fatal("default or explicit member mode incorrect")
    }
}

func TestAudioChatFlatTrustedCompleteUsage(t *testing.T) {
    for _,tc:=range []struct{in,out,total int; cache,more any; cost int64; ok bool}{
        {143,6,149,nil,16,1891,true},
        {143,7,150,0,nil,2083,true},
        {0,7,7,nil,nil,224,true},
        {143,7,150,nil,nil,0,false},
        {2,7,9,1,2,0,false},
        {2,7,10,1,nil,0,false},
    } {
        v,_:=json.Marshal(map[string]any{"model":Model,"usage":map[string]any{
            "prompt_tokens":tc.in,"completion_tokens":tc.out,"total_tokens":tc.total,"cached_tokens":tc.cache,
            "prompt_tokens_details":map[string]any{"cached_tokens":tc.more},
        }})
        _,cost,ok:=ObserveComplete(v)
        if cost!=tc.cost||ok!=tc.ok {t.Fatalf("cost=%d ok=%v want=%d %v",cost,ok,tc.cost,tc.ok)}
    }
    if _,_,ok:=ObserveComplete([]byte("{\"model\":\"stepaudio-2.5-chat\",\"usage\":"));ok {t.Fatal("truncated JSON priced")}
}
