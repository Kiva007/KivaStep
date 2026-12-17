//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

var errScheduledCaller=errors.New("scheduled caller could not verify a durable page receipt")

type ScheduledCallerReport struct {
	Pages int `json:"pages"`
	Scanned int `json:"scanned"`
	Settled int `json:"settled"`
	Released int `json:"released"`
	Reviewed int `json:"reviewed"`
	RecoveredReceipts int `json:"recovered_receipts"`
	LastRow int64 `json:"last_row"`
	Done bool `json:"done"`
}

func scheduledCallerID(cycle string,page int)string{
	hash:=sha256.Sum256([]byte(cycle))
	return "cycle-"+hex.EncodeToString(hash[:])+ "-"+strconv.Itoa(page)
}

func RunScheduledCaller(ctx context.Context,socket,cycle string,limit,maxPages int)(ScheduledCallerReport,error){
	var report ScheduledCallerReport
	if os.Geteuid()==0||!filepath.IsAbs(socket)||filepath.Clean(socket)!=socket||
		filepath.Base(socket)!=schedulerSocketName||!manualDisposalID.MatchString(cycle)||
		limit<1||limit>scheduledPageMax||maxPages<1||maxPages>64{return report,errInput}
	for page:=0;page<maxPages;page++{
		id:=scheduledCallerID(cycle,page)
		submit:=map[string]any{"op":"submit","job_id":id,"after_row_id":report.LastRow,"limit":limit}
		query:=map[string]any{"op":"query","job_id":id}
		result,err:=exchangeScheduledCaller(ctx,socket,submit)
		if err!=nil||result.State=="unavailable"{
			result,err=exchangeScheduledCaller(ctx,socket,query)
			if err!=nil{return report,errScheduledCaller}
			if result.JobID==id&&result.State=="not_found"{result,err=exchangeScheduledCaller(ctx,socket,submit)}
			if err==nil&&result.State=="completed"{report.RecoveredReceipts++}
		}
		if err!=nil||result.JobID!=id||result.State!="completed"||result.Scanned<0||result.Scanned>limit||
			result.Settled<0||result.Released<0||result.Reviewed<0||result.Unchanged<0||
			result.Settled>limit||result.Released>limit||result.Reviewed>limit||result.Unchanged>limit||
			result.Settled+result.Released+result.Reviewed+result.Unchanged!=result.Scanned||
			(result.Scanned==0&&result.LastRow!=report.LastRow)||(result.Scanned>0&&result.LastRow<=report.LastRow){
			return report,errScheduledCaller
		}
		report.Pages++
		report.Scanned+=result.Scanned
		report.Settled+=result.Settled
		report.Released+=result.Released
		report.Reviewed+=result.Reviewed
		report.LastRow=result.LastRow
		if result.Scanned<limit{report.Done=true;return report,nil}
	}
	return report,nil
}

func exchangeScheduledCaller(ctx context.Context,socket string,command map[string]any)(scheduledResult,error){
	var out scheduledResult
	real,err:=filepath.EvalSymlinks(socket)
	if err!=nil||real!=socket{return out,errScheduledCaller}
	info,err:=os.Lstat(socket)
	if err!=nil||info.Mode()&os.ModeSocket==0||info.Mode().Perm()&0o007!=0{return out,errScheduledCaller}
	conn,err:=(&net.Dialer{Timeout:3*time.Second}).DialContext(ctx,"unix",socket)
	if err!=nil{return out,errScheduledCaller}
	defer conn.Close()
	stop:=context.AfterFunc(ctx,func(){_ = conn.Close()});defer stop()
	_ = conn.SetDeadline(time.Now().Add(16*time.Second))
	if err=json.NewEncoder(conn).Encode(command);err!=nil{return out,errScheduledCaller}
	line,err:=bufio.NewReader(io.LimitReader(conn,2049)).ReadBytes('\n')
	if err!=nil||len(line)>2048||json.Unmarshal(line,&out)!=nil{return out,errScheduledCaller}
	return out,nil
}
