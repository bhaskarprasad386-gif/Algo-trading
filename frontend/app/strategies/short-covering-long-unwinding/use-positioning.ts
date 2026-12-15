"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { getDashboardWsUrl } from "@/lib/config";
import { type Connection, type Live, validFrame } from "./model";

const MAX_FRAME_CHARS=128*1024; // bounded result + API metadata, not a tick-age limit

export function usePositioning() {
  const [data,setData]=useState<Live|null>(null);
  const [error,setError]=useState<string|null>(null);
  const [connection,setConnection]=useState<Connection>("waiting");
  const reconnect=useRef<()=>void>(()=>{});
  const refresh=useCallback(()=>reconnect.current(),[]);
  useEffect(()=>{
    let disposed=false, socket:WebSocket|null=null, retry:ReturnType<typeof setTimeout>|undefined;
    let deadline:ReturnType<typeof setTimeout>|undefined, raf:number|undefined, pending:Live|null=null;
    let failures=0;
    const clearPending=()=>{if(raf!==undefined) cancelAnimationFrame(raf);raf=undefined;pending=null;};
    const close=()=>{
      clearTimeout(retry);clearTimeout(deadline);clearPending();
      const old=socket;socket=null;old?.close();
    };
    const fail=(message:string)=>{
      close();setError(message);setConnection("disconnected");
      if(!disposed && document.visibilityState!=="hidden")
        retry=setTimeout(connect,Math.min(15000,1000*2**Math.min(failures++,4))+Math.random()*250);
    };
    const connect=()=>{
      if(disposed||socket||document.visibilityState==="hidden")return;
      clearTimeout(retry);setConnection("connecting");
      let ws:WebSocket;
      try{ws=new WebSocket(getDashboardWsUrl()+"/api/v1/scanner/positioning/live/ws");}
      catch{fail("Connection unavailable");return;}
      socket=ws;
      const current=()=>!disposed&&socket===ws;
      deadline=setTimeout(()=>{if(current())fail("Connection timed out");},6000);
      ws.onmessage=event=>{
        if(!current())return;
        try{
          if(typeof event.data!=="string"||event.data.length>MAX_FRAME_CHARS)throw Error("Invalid payload");
          const next:unknown=JSON.parse(event.data);
          if(!validFrame(next))throw Error("Invalid response");
          clearTimeout(deadline);
          // Browser-only latest-display coalescing; every accepted observation
          // is still calculated server-side, and the bounded event ring remains intact.
          pending=next;
          if(raf===undefined)raf=requestAnimationFrame(()=>{
            raf=undefined;
            if(!current()||!pending)return;
            setData(pending);pending=null;setError(null);setConnection("connected");failures=0;
          });
          deadline=setTimeout(()=>{if(current())fail("Browser stream interrupted");},10000);
        }catch{fail("Invalid live response");}
      };
      ws.onerror=ws.onclose=()=>{if(current())fail("Browser stream disconnected");};
    };
    reconnect.current=()=>{close();failures=0;setError(null);connect();};
    const visibility=()=>{
      if(document.visibilityState==="hidden"){close();setConnection("paused");}
      else{failures=0;connect();}
    };
    document.addEventListener("visibilitychange",visibility);visibility();
    return()=>{disposed=true;close();document.removeEventListener("visibilitychange",visibility);reconnect.current=()=>{};};
  },[]);
  return {data,error,connection,refresh};
}
