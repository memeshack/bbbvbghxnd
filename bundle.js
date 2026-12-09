(function(scopedUnbound,scopedPatcher,scopedLogger){"use strict";
var PLUGIN_ID="unbound.batch-media-queue";
var DEFAULT_CONFIG={"batchSize":10,"delayMs":1500,"maxSelection":100,"captionMode":"first","showToasts":true,"retryOnRateLimit":true};
var unpatches=[];
var activeQueues=new Map();
var isDispatchingBatch=false;
var pluginStopped=false;

function getUnbound(){
  if(scopedUnbound)return scopedUnbound;
  if(typeof globalThis!=="undefined"&&globalThis.unbound)return globalThis.unbound;
  if(typeof window!=="undefined"&&window.unbound)return window.unbound;
  return null;
}

function logWarn(msg,err){
  try{
    if(scopedLogger&&typeof scopedLogger.warn==="function"){scopedLogger.warn(msg,err||"");return;}
    console.warn("[BatchMediaQueue] "+msg,err||"");
  }catch(_){}
}

function logError(msg,err){
  try{
    if(scopedLogger&&typeof scopedLogger.error==="function"){scopedLogger.error(msg,err||"");return;}
    console.error("[BatchMediaQueue] "+msg,err||"");
  }catch(_){}
}

function clamp(num,min,max){
  if(!Number.isFinite(num))return min;
  return Math.min(max,Math.max(min,Math.round(num)));
}

function getConfig(){
  var api=getUnbound();
  try{
    var store=api&&(api.storage||api.settings);
    if(store&&typeof store.get==="function"){
      return {
        batchSize:clamp(Number(store.get(PLUGIN_ID,"batchSize",DEFAULT_CONFIG.batchSize)),1,10),
        delayMs:clamp(Number(store.get(PLUGIN_ID,"delayMs",DEFAULT_CONFIG.delayMs)),400,6000),
        maxSelection:clamp(Number(store.get(PLUGIN_ID,"maxSelection",DEFAULT_CONFIG.maxSelection)),20,999),
        captionMode:store.get(PLUGIN_ID,"captionMode",DEFAULT_CONFIG.captionMode)||DEFAULT_CONFIG.captionMode,
        showToasts:Boolean(store.get(PLUGIN_ID,"showToasts",DEFAULT_CONFIG.showToasts)),
        retryOnRateLimit:Boolean(store.get(PLUGIN_ID,"retryOnRateLimit",DEFAULT_CONFIG.retryOnRateLimit))
      };
    }
  }catch(_){}
  return DEFAULT_CONFIG;
}

function sleep(ms){
  return new Promise(function(resolve){setTimeout(resolve,ms);});
}

function chunkArray(items,size){
  var chunks=[];
  for(var i=0;i<items.length;i+=size){
    chunks.push(items.slice(i,i+size));
  }
  return chunks;
}

function notify(tone,message){
  var cfg=getConfig();
  if(!cfg.showToasts&&tone!=="error")return;
  var api=getUnbound();
  try{
    var toasts=api&&api.toasts;
    if(!toasts)return;
    var icon=tone==="success"?"CircleCheckIcon":tone==="error"?"CircleXIcon":"CircleInformationIcon";
    if(typeof toasts.show==="function"){
      toasts.show({title:"Batch Media Queue",content:message,icon:icon});
      return;
    }
    if(typeof toasts.showToast==="function"){
      toasts.showToast({title:"Batch Media Queue",content:message});
      return;
    }
  }catch(_){}
}

function formatBatchContent(baseContent,batchIndex,totalBatches,mode){
  var text=typeof baseContent==="string"?baseContent.trim():"";
  if(mode==="numbered"){
    var prefix="["+(batchIndex+1)+"/"+totalBatches+"]";
    return text?prefix+" "+text:prefix;
  }
  if(mode==="last"){
    return batchIndex===totalBatches-1?text:"";
  }
  return batchIndex===0?text:"";
}

function getPatcher(api){
  if(scopedPatcher&&typeof scopedPatcher.instead==="function")return scopedPatcher;
  if(api&&api.patcher){
    if(typeof api.patcher.create==="function")return api.patcher.create(PLUGIN_ID);
    return api.patcher;
  }
  return null;
}

function normalizePatchContext(firstArg,secondArg,fallbackThis){
  if(firstArg&&typeof firstArg==="object"&&!Array.isArray(firstArg)&&Array.isArray(firstArg.args)){
    return {
      args:firstArg.args,
      self:firstArg.this!==undefined?firstArg.this:fallbackThis,
      original:typeof firstArg.original==="function"?firstArg.original:secondArg
    };
  }
  return {
    args:Array.isArray(firstArg)?firstArg:[],
    self:fallbackThis,
    original:secondArg
  };
}

function safePatch(p,kind,target,method,handler){
  if(!p||!target||typeof target[method]!=="function"||typeof p[kind]!=="function")return;
  try{
    var unpatch=p[kind](target,method,handler);
    if(typeof unpatch==="function")unpatches.push(unpatch);
  }catch(err){
    logWarn("Failed to patch "+method,err);
  }
}

function findByProps(metro,props){
  if(!metro)return null;
  try{
    if(typeof metro.findByProps==="function"){
      var mod=metro.findByProps.apply(metro,props);
      if(mod)return mod;
    }
    if(metro.filters&&typeof metro.find==="function"){
      return metro.find(metro.filters.byProps.apply(metro.filters,props));
    }
  }catch(_){}
  return null;
}

function findAllByProp(metro,prop){
  if(!metro)return [];
  try{
    if(typeof metro.findAllByProps==="function"){
      return metro.findAllByProps(prop)||[];
    }
    if(metro.filters&&typeof metro.find==="function"){
      var one=metro.find(metro.filters.byProps(prop));
      return one?[one]:[];
    }
  }catch(_){}
  return [];
}

function elevateLimitProps(obj,maxLimit){
  if(!obj||typeof obj!=="object")return;
  var keys=["maxCount","maxFiles","maxFileCount","selectionLimit","maxSelectionCount","maxSelectable","maxAttachmentCount","maxUploads"];
  for(var i=0;i<keys.length;i++){
    var k=keys[i];
    if(typeof obj[k]==="number"&&obj[k]>0&&obj[k]<=10){
      obj[k]=maxLimit;
    }
  }
}

async function dispatchBatchWithRetry(originalFn,self,payloadArgs,cfg){
  var attempts=0;
  var maxAttempts=cfg.retryOnRateLimit?3:1;
  while(attempts<maxAttempts){
    attempts+=1;
    try{
      isDispatchingBatch=true;
      var res=originalFn.apply(self,payloadArgs);
      if(res&&typeof res.then==="function"){
        await res;
      }
      return true;
    }catch(err){
      var status=err&&(err.status||(err.body&&err.body.code));
      var retryAfter=err&&(err.retry_after||(err.body&&err.body.retry_after));
      if((status===429||retryAfter)&&attempts<maxAttempts){
        var waitMs=retryAfter?Math.ceil(Number(retryAfter)*1000)+350:cfg.delayMs*attempts*2;
        notify("info","Rate limit hit — retrying in "+(waitMs/1000).toFixed(1)+"s...");
        await sleep(waitMs);
      }else{
        throw err;
      }
    }finally{
      isDispatchingBatch=false;
    }
  }
  return false;
}

function start(){
  pluginStopped=false;
  var api=getUnbound();
  if(!api||!api.metro){
    logWarn("Unbound Metro runtime unavailable.");
    return;
  }

  var metro=api.metro;
  var p=getPatcher(api);
  if(!p){
    logWarn("Unbound Patcher unavailable.");
    return;
  }

  var limitMods=findAllByProp(metro,"MAX_UPLOAD_COUNT")
    .concat(findAllByProp(metro,"MAX_ATTACHMENTS"))
    .concat(findAllByProp(metro,"MAX_ATTACHMENT_COUNT"));

  limitMods.forEach(function(mod){
    ["MAX_UPLOAD_COUNT","MAX_ATTACHMENTS","MAX_ATTACHMENT_COUNT"].forEach(function(prop){
      try{
        if(typeof mod[prop]==="number"&&mod[prop]===10){
          var originalVal=mod[prop];
          var desc=Object.getOwnPropertyDescriptor(mod,prop);
          if(!desc||desc.configurable||desc.writable){
            Object.defineProperty(mod,prop,{
              configurable:true,
              enumerable:true,
              get:function(){return getConfig().maxSelection;}
            });
            unpatches.push(function(){
              try{
                Object.defineProperty(mod,prop,{configurable:true,enumerable:true,writable:true,value:originalVal});
              }catch(_){}
            });
          }
        }
      }catch(_){}
    });
  });

  var AttachmentActions=findByProps(metro,["addFiles","clearAll"])||findByProps(metro,["addFile","setUploads"]);
  var FluxDispatcher=(api.flux&&typeof api.flux.dispatch==="function"?api.flux:null)||findByProps(metro,["dispatch","subscribe"]);

  if(AttachmentActions&&typeof AttachmentActions.addFiles==="function"){
    safePatch(p,"instead",AttachmentActions,"addFiles",function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      var payload=ctx.args[0];
      var files=payload&&Array.isArray(payload.files)?payload.files:null;
      var cfg=getConfig();

      if(!files||files.length<=10){
        return ctx.original.apply(ctx.self,ctx.args);
      }

      var allowed=files.slice(0,cfg.maxSelection);
      if(FluxDispatcher&&typeof FluxDispatcher.dispatch==="function"){
        FluxDispatcher.dispatch({
          type:"UPLOAD_ATTACHMENT_ADD_FILES",
          channelId:payload.channelId,
          draftType:payload.draftType,
          files:allowed,
          showLargeMessageDialog:false
        });
        notify("info","Staged "+allowed.length+" photos ("+Math.ceil(allowed.length/cfg.batchSize)+" batches on Send)");
        return;
      }

      return ctx.original.call(ctx.self,Object.assign({},payload,{files:allowed}));
    });
  }

  if(AttachmentActions&&typeof AttachmentActions.addFile==="function"){
    safePatch(p,"before",AttachmentActions,"addFile",function(a){
      var ctx=normalizePatchContext(a,null,this);
      if(ctx.args[0]&&typeof ctx.args[0]==="object"){
        ctx.args[0].showLargeMessageDialog=false;
      }
    });
  }

  var pickerMods=[
    findByProps(metro,["openMediaPicker"]),
    findByProps(metro,["launchImageLibrary"]),
    findByProps(metro,["pickMedia"]),
    findByProps(metro,["showMediaPicker"])
  ];
  pickerMods.forEach(function(mod){
    if(!mod)return;
    ["openMediaPicker","launchImageLibrary","pickMedia","showMediaPicker"].forEach(function(fn){
      if(typeof mod[fn]==="function"){
        safePatch(p,"before",mod,fn,function(a){
          var ctx=normalizePatchContext(a,null,this);
          var maxLimit=getConfig().maxSelection;
          for(var i=0;i<ctx.args.length;i++){
            elevateLimitProps(ctx.args[i],maxLimit);
          }
        });
      }
    });
  });

  var UploadModule=findByProps(metro,["uploadFiles"])||findByProps(metro,["uploadLocalFiles"])||findByProps(metro,["instantBatchUpload"]);
  if(UploadModule){
    var uploadFn=typeof UploadModule.uploadFiles==="function"?"uploadFiles":typeof UploadModule.uploadLocalFiles==="function"?"uploadLocalFiles":"instantBatchUpload";
    safePatch(p,"instead",UploadModule,uploadFn,function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      if(isDispatchingBatch||pluginStopped){
        return ctx.original.apply(ctx.self,ctx.args);
      }

      var firstArg=ctx.args[0];
      var isObj=firstArg&&typeof firstArg==="object"&&Array.isArray(firstArg.uploads);
      var uploads=isObj?firstArg.uploads:Array.isArray(ctx.args[1])?ctx.args[1]:null;
      var cfg=getConfig();

      if(!uploads||uploads.length<=cfg.batchSize){
        return ctx.original.apply(ctx.self,ctx.args);
      }

      var channelId=isObj?firstArg.channelId:ctx.args[0];
      var draftType=isObj?firstArg.draftType:0;
      var baseMsg=isObj?(firstArg.parsedMessage||{}):(ctx.args[2]||{});
      var baseContent=typeof baseMsg.content==="string"?baseMsg.content:"";
      var batches=chunkArray(uploads,cfg.batchSize);
      var totalPhotos=uploads.length;
      var totalBatches=batches.length;
      var token={cancelled:false};

      activeQueues.set(channelId,token);
      notify("info","Queued "+totalPhotos+" photos in "+totalBatches+" batches of "+cfg.batchSize);

      return (async function(){
        var sentPhotos=0;
        try{
          for(var i=0;i<totalBatches;i++){
            if(pluginStopped||token.cancelled){
              notify("info","Queue stopped after "+sentPhotos+"/"+totalPhotos+" photos");
              return;
            }
            var slice=batches[i];
            var batchText=formatBatchContent(baseContent,i,totalBatches,cfg.captionMode);
            var batchArgs;
            if(isObj){
              var nextPayload=Object.assign({},firstArg,{
                uploads:slice,
                parsedMessage:Object.assign({},baseMsg,{content:batchText}),
                options:i===0?firstArg.options:Object.assign({},firstArg.options||{},{messageReference:undefined})
              });
              batchArgs=[nextPayload];
            }else{
              batchArgs=ctx.args.slice();
              batchArgs[1]=slice;
              if(batchArgs[2]&&typeof batchArgs[2]==="object"){
                batchArgs[2]=Object.assign({},batchArgs[2],{content:batchText});
              }
            }

            notify("info","Sending batch "+(i+1)+"/"+totalBatches+" ("+slice.length+" photos)...");
            await dispatchBatchWithRetry(ctx.original,ctx.self,batchArgs,cfg);
            sentPhotos+=slice.length;

            if(i<totalBatches-1&&!pluginStopped&&!token.cancelled){
              await sleep(cfg.delayMs);
            }
          }

          if(AttachmentActions&&typeof AttachmentActions.clearAll==="function"){
            try{AttachmentActions.clearAll(channelId,draftType);}catch(_){}
          }
          notify("success","Sent all "+totalPhotos+" photos across "+totalBatches+" batches");
        }catch(err){
          logError("Batch upload failed",err);
          notify("error","Stopped at "+sentPhotos+"/"+totalPhotos+" photos");
          throw err;
        }finally{
          activeQueues.delete(channelId);
        }
      })();
    });
  }

  notify("info","Batch Media Queue ready (up to "+getConfig().maxSelection+" photos, "+getConfig().batchSize+"/batch)");
}

function stop(){
  pluginStopped=true;
  activeQueues.forEach(function(t){t.cancelled=true;});
  activeQueues.clear();
  while(unpatches.length>0){
    var fn=unpatches.pop();
    try{if(typeof fn==="function")fn();}catch(_){}
  }
  try{
    var p=getPatcher(getUnbound());
    if(p&&typeof p.unpatchAll==="function")p.unpatchAll();
  }catch(_){}
}

return {start:start,stop:stop};
})(typeof unbound!=="undefined"?unbound:undefined,typeof patcher!=="undefined"?patcher:undefined,typeof logger!=="undefined"?logger:undefined)