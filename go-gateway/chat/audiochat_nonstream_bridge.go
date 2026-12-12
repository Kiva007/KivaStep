package chat

import (
    "bytes"
    "context"
    "encoding/json"
    "errors"
    "net/http"
    "strings"
)

// AudioChatEntity contains private provider response bytes until they are
// delivered by the isolated route. Do not record Body in diagnostics.
type AudioChatEntity struct {
    Status int
    Header http.Header
    Body []byte
    UpstreamID string
}

// CompleteAudioChatEntity belongs only to the verified fixture transport.
// Use the shared fixed-path, fresh connection and whole-entity deadline,
// but leave Audio Chat policy to the separate adapter.
func (t *LocalTransport) CompleteAudioChatEntity(ctx context.Context, body []byte) (AudioChatEntity,error) {
    var out AudioChatEntity
    if t==nil||t.transport==nil {return out,errors.New("isolated audio chat transport unavailable")}
    req,ok:=obj(body)
    if !ok||stringValue(req["model"])!="stepaudio-2.5-chat"||
        (len(req["stream"])!=0&&!bytes.Equal(req["stream"],[]byte("false"))) {
        return out,errors.New("invalid prepared audio chat")
    }
    s,err:=t.transport.openWithBudget(ctx,t.transport.endpoint,body,t.key,chatNonstreamBudget,chatNonstreamBudget,false)
    if err!=nil {return out,messagesBridgeError(err)}
    defer s.close()
    out.Status,out.Header=s.resp.StatusCode,s.resp.Header
    header:=out.Header.Get("X-Request-Id")
    if safeID.MatchString(header)&&(t.key==""||!strings.Contains(header,t.key)) {out.UpstreamID=header}
    if out.Status<200||out.Status>=300 {return out,nil}
    raw,err:=s.nonstreamBody(maxReply)
    if err!=nil {return out,messagesBridgeError(err)}
    if t.key!="" {
        escaped,_:=json.Marshal(t.key)
        if bytes.Contains(raw,[]byte(t.key))||bytes.Contains(raw,escaped[1:len(escaped)-1]) {
            return out,errors.New("invalid isolated audio chat response")
        }
    }
    out.Body=raw
    return out,nil
}
