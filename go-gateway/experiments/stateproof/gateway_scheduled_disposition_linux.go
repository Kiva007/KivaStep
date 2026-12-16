//go:build linux

package stateproof

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"
	"strings"
)

const schedulerSocketName="scheduler.sock"
const scheduledPageMax=32
const createScheduledJobsTable=`CREATE TABLE IF NOT EXISTS go_disposition_jobs (
	job_id TEXT NOT NULL PRIMARY KEY, start_after INTEGER NOT NULL, page_limit INTEGER NOT NULL,
	last_row INTEGER NOT NULL, scanned INTEGER NOT NULL, settled INTEGER NOT NULL,
	released INTEGER NOT NULL, reviewed INTEGER NOT NULL, unchanged INTEGER NOT NULL)`

var errScheduledConflict=errors.New("scheduled disposition job parameters conflict")

type scheduledResult struct {
	JobID string `json:"job_id"`
	State string `json:"state"`
	LastRow int64 `json:"last_row"`
	Scanned int `json:"scanned"`
	Settled int `json:"settled"`
	Released int `json:"released"`
	Reviewed int `json:"reviewed"`
	Unchanged int `json:"unchanged"`
}

func scheduledLookup(ctx context.Context, q disposalReader,id string)(scheduledResult,int64,int,error){
	out:=scheduledResult{JobID:id,State:"completed"}
	var after int64
	var limit int
	err:=q.QueryRowContext(ctx,`SELECT start_after,page_limit,last_row,scanned,settled,released,reviewed,unchanged
FROM go_disposition_jobs WHERE job_id=?`,id).Scan(&after,&limit,&out.LastRow,&out.Scanned,&out.Settled,&out.Released,&out.Reviewed,&out.Unchanged)
	return out,after,limit,err
}

func (l *ledger) runScheduledPage(ctx context.Context,id string,after int64,limit int)(scheduledResult,error){
	if !manualDisposalID.MatchString(id)||after<0||limit<1||limit>scheduledPageMax{return scheduledResult{},errInput}
	t,err:=l.db.BeginTx(ctx,nil);if err!=nil{return scheduledResult{},err}
	defer t.Rollback()
	old,a,n,err:=scheduledLookup(ctx,t,id)
	if err==nil{
		if a!=after||n!=limit{return scheduledResult{},errScheduledConflict}
		return old,nil
	}
	if err!=sql.ErrNoRows{return scheduledResult{},err}
	rows,err:=t.tx.QueryContext(ctx,"SELECT rowid,id FROM requests WHERE status='unknown' AND rowid>? ORDER BY rowid LIMIT ?",after,limit)
	if err!=nil{return scheduledResult{},err}
	var batch []disposalCandidate
	for rows.Next(){
		var item disposalCandidate
		if err:=rows.Scan(&item.rowID,&item.id);err!=nil{rows.Close();return scheduledResult{},err}
		batch=append(batch,item)
	}
	err=rows.Err();rows.Close();if err!=nil{return scheduledResult{},err}
	out:=scheduledResult{JobID:id,State:"completed",LastRow:after}
	for _,item:=range batch{
		decision,err:=l.applyEvidenceDisposalInTx(ctx,t,item.id,false)
		if err!=nil{return scheduledResult{},err}
		out.LastRow=item.rowID
		out.Scanned++
		switch decision.state{
		case disposalSettled:out.Settled++
		case disposalReleased:out.Released++
		case disposalReview:out.Reviewed++
		default:out.Unchanged++
		}
	}
	if _,err:=t.ExecContext(ctx,`INSERT INTO go_disposition_jobs
(job_id,start_after,page_limit,last_row,scanned,settled,released,reviewed,unchanged) VALUES (?,?,?,?,?,?,?,?,?)`,
	id,after,limit,out.LastRow,out.Scanned,out.Settled,out.Released,out.Reviewed,out.Unchanged);err!=nil{return scheduledResult{},err}
	if err:=t.Commit();err!=nil{return scheduledResult{},err}
	return out,nil
}

func (l *ledger) activateScheduledJobs(ctx context.Context)error{
	t,err:=l.db.BeginTx(ctx,nil);if err!=nil{return err}
	defer t.Rollback()
	if _,err=t.ExecContext(ctx,createScheduledJobsTable);err!=nil{return err}
	var definition string
	if err:=t.QueryRowContext(ctx,"SELECT sql FROM main.sqlite_schema WHERE type='table' AND name='go_disposition_jobs'").Scan(&definition);err!=nil{return err}
	normalize:=func(s string)string{return strings.Join(strings.Fields(s)," ")}
	if normalize(definition)!=normalize(strings.Replace(createScheduledJobsTable," IF NOT EXISTS","",1)){return errInput}
	return t.Commit()
}

func startScheduledDisposition(ctx context.Context,l *ledger,cfg privateDispositionConfig,requireIdentity bool)(*privateDispositionService,error){
	return startPrivateUnix(ctx,l,cfg,schedulerSocketName,requireIdentity,serveScheduledDisposition)
}

func serveScheduledDisposition(base context.Context,l *ledger,conn *net.UnixConn,allowed uint32){
	defer conn.Close()
	write:=func(out scheduledResult){
		_ = conn.SetWriteDeadline(time.Now().Add(time.Second));_ = json.NewEncoder(conn).Encode(out)
	}
	if !privateDispositionPeer(conn,allowed){write(scheduledResult{State:"denied"});return}
	_ = conn.SetReadDeadline(time.Now().Add(3*time.Second))
	line,err:=bufio.NewReader(io.LimitReader(conn,privateDispositionMaxRequest+1)).ReadBytes('\n')
	if err!=nil||len(line)>privateDispositionMaxRequest{write(scheduledResult{State:"invalid"});return}
	fields,err:=decodeScheduledCommand(line)
	if err!=nil{write(scheduledResult{State:"invalid"});return}
	ctx,cancel:=context.WithTimeout(base,12*time.Second);defer cancel()
	var out scheduledResult
	if fields.op=="query"{
		out,_,_,err=scheduledLookup(ctx,l.db,fields.id)
		if err==sql.ErrNoRows{write(scheduledResult{JobID:fields.id,State:"not_found"});return}
	}else{
		out,err=l.runScheduledPage(ctx,fields.id,fields.after,fields.limit)
	}
	if err!=nil{
		state:="unavailable";if errors.Is(err,errScheduledConflict){state="conflict"}
		write(scheduledResult{JobID:fields.id,State:state});return
	}
	write(out)
}

type scheduledCommand struct{op,id string;after int64;limit int}

func decodeScheduledCommand(line []byte)(scheduledCommand,error){
	var c scheduledCommand
	d:=json.NewDecoder(bytes.NewReader(line))
	begin,err:=d.Token();if err!=nil||begin!=json.Delim('{'){return c,errInput}
	seen:=map[string]bool{}
	for d.More(){
		field,err:=d.Token()
		name,ok:=field.(string);if err!=nil||!ok||seen[name]{return c,errInput}
		seen[name]=true
		switch name{
		case "op":err=d.Decode(&c.op)
		case "job_id":err=d.Decode(&c.id)
		case "after_row_id":
			var value *int64;err=d.Decode(&value);if value==nil{return c,errInput};c.after=*value
		case "limit":
			var value *int;err=d.Decode(&value);if value==nil{return c,errInput};c.limit=*value
		default:return c,errInput
		}
		if err!=nil{return c,errInput}
	}
	end,err:=d.Token()
	if err!=nil||end!=json.Delim('}')||d.Decode(new(any))!=io.EOF||!manualDisposalID.MatchString(c.id){return c,errInput}
	if c.op=="query"&&len(seen)==2{return c,nil}
	if c.op=="submit"&&len(seen)==4&&c.after>=0&&c.limit>0&&c.limit<=scheduledPageMax{return c,nil}
	return c,errInput
}
