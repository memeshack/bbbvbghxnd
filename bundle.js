(function(scopedUnbound,scopedPatcher,scopedLogger,scopedCommands){"use strict";
var PLUGIN_ID="unbound.batch-media-queue";
var DEFAULT_CONFIG={"batchSize":10,"delayMs":1500,"maxSelection":0,"captionMode":"first","showToasts":true,"retryOnRateLimit":true};
var MAX_VISIBLE_SLOTS=9;
var unpatches=[];
var overflowByChannel=new Map();
var activeQueues=new Map();
var isDispatchingBatch=false;
var isClearingForSend=false;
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
        maxSelection:clamp(Number(store.get(PLUGIN_ID,"maxSelection",DEFAULT_CONFIG.maxSelection)),0,999999),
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

function nextSnowflakeNonce(offset){
  try{
    var discordEpoch=1420070400000;
    var ms=BigInt(Math.max(1,Date.now()-discordEpoch));
    var inc=BigInt((Math.floor(Math.random()*2048)+(offset||1))&4095);
    return ((ms<<22n)|inc).toString();
  }catch(_){
    return String(Date.now())+String(1000+((offset||1)%8999));
  }
}

function findAttachmentSlot(args){
  var keys=["attachmentsToUpload","uploads","attachments"];
  for(var idx=1;idx<args.length;idx++){
    var obj=args[idx];
    if(!obj||typeof obj!=="object"||Array.isArray(obj))continue;
    for(var k=0;k<keys.length;k++){
      var prop=keys[k];
      if(Array.isArray(obj[prop])&&obj[prop].length>0){
        return {argIndex:idx,prop:prop,items:obj[prop]};
      }
    }
  }
  return null;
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

function fileKeyOf(item){
  if(!item||typeof item!=="object")return "";
  return String(item.uri||item.originalUri||item.id||(item.item&&(item.item.uri||item.item.id))||item.filename||"");
}

function toUploadItem(raw,fallbackIdx){
  if(!raw||typeof raw!=="object")return null;
  var src=raw.item&&typeof raw.item==="object"?raw.item:raw;
  var uri=src.uri||src.originalUri||raw.uri;
  if(!uri)return null;
  var name=(src.filename||src.fileName||raw.filename||"").trim();
  if(!name){
    var seg=String(uri).split("/").pop()||"";
    name=seg.split("?")[0]||("photo_"+(fallbackIdx+1)+".jpg");
  }
  return {
    id:src.id||uri,
    origin:typeof src.origin==="number"?src.origin:1,
    uri:uri,
    originalUri:src.originalUri||uri,
    mimeType:src.mimeType||src.type||"image/jpeg",
    filename:name,
    width:src.width,
    height:src.height,
    playableDuration:src.playableDuration!=null?src.playableDuration:(src.duration!=null?src.duration:null),
    platform:typeof src.platform==="number"?src.platform:0,
    createdUsingInAppCamera:Boolean(src.createdUsingInAppCamera)
  };
}

function isCloudUploadInstance(obj){
  return Boolean(obj&&typeof obj==="object"&&typeof obj.upload==="function");
}

function getStagedCount(api,metro,channelId,draftType){
  try{
    var store=(api.flux&&typeof api.flux.getStore==="function"&&(api.flux.getStore("UploadAttachment")||api.flux.getStore("UploadAttachmentStore")))||findByProps(metro,["getUploads","getUploadCount"])||findByProps(metro,["getUploads"]);
    if(store){
      if(typeof store.getUploadCount==="function"){
        var c=store.getUploadCount(channelId,draftType||0);
        if(typeof c==="number")return c;
      }
      if(typeof store.getUploads==="function"){
        var list=store.getUploads(channelId,draftType||0);
        if(Array.isArray(list))return list.length;
      }
    }
  }catch(_){}
  return 0;
}

function getSelectedChannelId(api,metro){
  try{
    var store=(api.flux&&typeof api.flux.getStore==="function"&&(api.flux.getStore("SelectedChannel")||api.flux.getStore("SelectedChannelStore")))||findByProps(metro,["getChannelId","getLastSelectedChannelId"]);
    if(store&&typeof store.getChannelId==="function")return store.getChannelId();
  }catch(_){}
  return null;
}

async function sendBatchViaRest(REST,CloudUploader,channelId,batchItems,batchText,batchNonce,replyRef,cfg){
  var cloudUploads=batchItems.map(function(entry,idx){
    if(isCloudUploadInstance(entry))return entry;
    var norm=toUploadItem(entry,idx);
    return new CloudUploader.CloudUpload(norm,channelId,idx,true);
  });

  await Promise.all(cloudUploads.map(function(u){
    if(u.status==="COMPLETED"&&u.uploadedFilename)return Promise.resolve();
    return u.upload();
  }));

  var uploaded=cloudUploads.filter(function(u){return Boolean(u.uploadedFilename);});
  if(uploaded.length===0){
    throw new Error("Discord CDN upload did not return an uploaded filename.");
  }

  var body={
    content:batchText,
    nonce:batchNonce,
    tts:false,
    attachments:uploaded.map(function(u,idx){
      return {
        id:String(idx),
        filename:u.filename||("photo_"+(idx+1)+".jpg"),
        uploaded_filename:u.uploadedFilename
      };
    })
  };
  if(replyRef){
    body.message_reference=replyRef;
  }

  var attempts=0;
  var maxAttempts=cfg.retryOnRateLimit?4:1;
  while(attempts<maxAttempts){
    attempts+=1;
    try{
      await REST.post({
        url:"/channels/"+channelId+"/messages",
        body:body
      });
      return true;
    }catch(err){
      var status=err&&(err.status||(err.body&&err.body.code));
      var retryAfter=err&&(err.retry_after||(err.body&&err.body.retry_after));
      if((status===429||retryAfter)&&attempts<maxAttempts){
        var waitMs=retryAfter?Math.ceil(Number(retryAfter)*1000)+400:cfg.delayMs*attempts*2;
        notify("info","Rate limit hit — retrying in "+(waitMs/1000).toFixed(1)+"s...");
        await sleep(waitMs);
      }else{
        throw err;
      }
    }
  }
  return false;
}

async function dispatchFallbackWithRetry(originalFn,self,payloadArgs,cfg){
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
        var waitMs=retryAfter?Math.ceil(Number(retryAfter)*1000)+400:cfg.delayMs*attempts*2;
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

  var REST=(metro.common&&metro.common.REST)||findByProps(metro,["post","patch","get"]);
  var CloudUploader=findByProps(metro,["CloudUpload"]);
  var ImagePicker=findByProps(metro,["launchImageLibraryAsync"]);
  var AttachmentActions=findByProps(metro,["addFile","popFirstFile"])||findByProps(metro,["addFiles","clearAll"])||findByProps(metro,["addFile","setUploads"]);
  var FluxDispatcher=(api.flux&&typeof api.flux.dispatch==="function"?api.flux:null)||findByProps(metro,["dispatch","subscribe"]);

  function clearComposerDraft(channelId,draftType){
    isClearingForSend=true;
    try{
      if(AttachmentActions&&typeof AttachmentActions.clearAll==="function"){
        AttachmentActions.clearAll(channelId,draftType||0);
      }
      if(FluxDispatcher&&typeof FluxDispatcher.dispatch==="function"){
        FluxDispatcher.dispatch({type:"UPLOAD_ATTACHMENT_CLEAR_ALL_FILES",channelId:channelId,draftType:draftType||0});
      }
    }catch(_){}
    finally{
      isClearingForSend=false;
    }
  }

  async function runUnlimitedQueue(channelId,allItems,baseContent,replyRef,fallbackOriginal,fallbackSelf,fallbackArgs,fallbackSlot){
    var cfg=getConfig();
    var batches=chunkArray(allItems,cfg.batchSize);
    var totalPhotos=allItems.length;
    var totalBatches=batches.length;
    var token={cancelled:false};
    var useDirectRest=Boolean(REST&&typeof REST.post==="function"&&CloudUploader&&CloudUploader.CloudUpload);

    activeQueues.set(channelId,token);
    notify("info","Queued "+totalPhotos+" photos in "+totalBatches+" batches of "+cfg.batchSize);
    clearComposerDraft(channelId,0);

    var sentPhotos=0;
    try{
      for(var i=0;i<totalBatches;i++){
        if(pluginStopped||token.cancelled){
          notify("info","Stopped after "+sentPhotos+"/"+totalPhotos+" photos");
          return;
        }
        var slice=batches[i];
        var batchText=formatBatchContent(baseContent,i,totalBatches,cfg.captionMode);
        var freshNonce=nextSnowflakeNonce(i+1);

        notify("info","Uploading batch "+(i+1)+"/"+totalBatches+" ("+slice.length+" photos)...");

        if(useDirectRest){
          await sendBatchViaRest(REST,CloudUploader,channelId,slice,batchText,freshNonce,i===0?replyRef:undefined,cfg);
        }else if(fallbackOriginal&&fallbackArgs&&fallbackSlot){
          var batchArgs=fallbackArgs.slice();
          var baseMsg=(fallbackArgs[1]&&typeof fallbackArgs[1]==="object")?fallbackArgs[1]:{};
          var baseOpts=fallbackArgs[fallbackSlot.argIndex];
          if(fallbackSlot.argIndex===1){
            var nextM=Object.assign({},baseMsg,{content:batchText});
            nextM[fallbackSlot.prop]=slice;
            if(i>0&&"nonce" in nextM)nextM.nonce=freshNonce;
            batchArgs[1]=nextM;
          }else{
            var nextMO=Object.assign({},baseMsg,{content:batchText});
            if(i>0&&"nonce" in nextMO)nextMO.nonce=freshNonce;
            batchArgs[1]=nextMO;
            var nextO=Object.assign({},baseOpts);
            nextO[fallbackSlot.prop]=slice;
            if(i>0){
              if("nonce" in nextO)nextO.nonce=freshNonce;
              if("messageReference" in nextO)nextO.messageReference=undefined;
              if("replyOptions" in nextO)nextO.replyOptions=undefined;
            }
            batchArgs[fallbackSlot.argIndex]=nextO;
          }
          await dispatchFallbackWithRetry(fallbackOriginal,fallbackSelf,batchArgs,cfg);
        }else{
          throw new Error("Discord upload service unavailable.");
        }

        sentPhotos+=slice.length;
        if(i<totalBatches-1&&!pluginStopped&&!token.cancelled){
          await sleep(cfg.delayMs);
        }
      }

      notify("success","Sent all "+totalPhotos+" photos across "+totalBatches+" batches");
    }catch(err){
      logError("Batch queue failed",err);
      notify("error","Stopped at "+sentPhotos+"/"+totalPhotos+" photos: "+(err&&err.message?err.message:"Upload failed"));
      throw err;
    }finally{
      activeQueues.delete(channelId);
    }
  }

  // 1. Lift Discord's client-side MAX_UPLOAD_COUNT / MAX_ATTACHMENTS constants everywhere
  var limitMods=findAllByProp(metro,"MAX_UPLOAD_COUNT")
    .concat(findAllByProp(metro,"MAX_ATTACHMENTS"))
    .concat(findAllByProp(metro,"MAX_ATTACHMENT_COUNT"))
    .concat(metro.common&&metro.common.Constants?[metro.common.Constants]:[]);

  limitMods.forEach(function(mod){
    if(!mod||typeof mod!=="object")return;
    ["MAX_UPLOAD_COUNT","MAX_ATTACHMENTS","MAX_ATTACHMENT_COUNT","MAX_ATTACHMENTS_PER_MESSAGE"].forEach(function(prop){
      try{
        if(typeof mod[prop]==="number"&&mod[prop]===10){
          var originalVal=mod[prop];
          var desc=Object.getOwnPropertyDescriptor(mod,prop);
          if(!desc||desc.configurable||desc.writable){
            Object.defineProperty(mod,prop,{
              configurable:true,
              enumerable:true,
              get:function(){var m=getConfig().maxSelection;return m>0?m:Number.MAX_SAFE_INTEGER;}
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

  // 2. Patch Discord's real system photo picker (ImagePicker.launchImageLibraryAsync) -> selectionLimit: 0 (TRUE UNLIMITED!)
  if(ImagePicker&&typeof ImagePicker.launchImageLibraryAsync==="function"){
    safePatch(p,"before",ImagePicker,"launchImageLibraryAsync",function(a){
      var ctx=normalizePatchContext(a,null,this);
      var opts=ctx.args[0];
      if(opts&&typeof opts==="object"){
        var cfgMax=getConfig().maxSelection;
        // On iOS PHPicker & Android Photo Picker (launchImageLibraryAsync), selectionLimit: 0 = unlimited!
        opts.selectionLimit=cfgMax>0?cfgMax:0;
      }
    });
  }

  var otherPickers=[
    findByProps(metro,["openMediaPicker"]),
    findByProps(metro,["launchImageLibrary"]),
    findByProps(metro,["pickMedia"]),
    findByProps(metro,["showMediaPicker"])
  ];
  otherPickers.forEach(function(mod){
    if(!mod)return;
    ["openMediaPicker","launchImageLibrary","pickMedia","showMediaPicker"].forEach(function(fn){
      if(typeof mod[fn]==="function"){
        safePatch(p,"before",mod,fn,function(a){
          var ctx=normalizePatchContext(a,null,this);
          var cfgMax=getConfig().maxSelection;
          for(var i=0;i<ctx.args.length;i++){
            var obj=ctx.args[i];
            if(!obj||typeof obj!=="object")continue;
            if(typeof obj.selectionLimit==="number")obj.selectionLimit=cfgMax>0?cfgMax:0;
            ["maxCount","maxFiles","maxFileCount","maxSelectionCount","maxSelectable","maxAttachmentCount","maxUploads"].forEach(function(k){
              if(typeof obj[k]==="number"&&obj[k]>0&&obj[k]<=10){
                obj[k]=cfgMax>0?cfgMax:999999;
              }
            });
          }
        });
      }
    });
  });

  // 3. Overflow Staging via flux.interceptAction: keeps Discord's native store at <= 9 so the in-app gallery NEVER locks at 10!
  function stageFilesForChannel(channelId,draftType,incomingFiles,rawAction){
    var cfg=getConfig();
    var currentVisible=getStagedCount(api,metro,channelId,draftType);
    var overflow=overflowByChannel.get(channelId)||[];
    var roomInVisible=Math.max(0,MAX_VISIBLE_SLOTS-currentVisible);

    // If everything fits comfortably inside Discord's <10 visible slots and there is no overflow yet, let Discord handle normally
    if(incomingFiles.length<=roomInVisible&&overflow.length===0){
      return false;
    }

    var toVisible=incomingFiles.slice(0,roomInVisible);
    var toOverflow=incomingFiles.slice(roomInVisible);

    // Deduplicate toggle taps if user taps an already-overflowed photo again
    var existingKeys=new Set(overflow.map(fileKeyOf));
    var addedOverflow=0;
    for(var i=0;i<toOverflow.length;i++){
      var item=toOverflow[i];
      var key=fileKeyOf(item);
      if(cfg.maxSelection>0&&(currentVisible+toVisible.length+overflow.length)>=cfg.maxSelection){
        break;
      }
      if(key&&existingKeys.has(key)){
        continue;
      }
      overflow.push(item);
      if(key)existingKeys.add(key);
      addedOverflow+=1;
    }

    overflowByChannel.set(channelId,overflow);

    if(toVisible.length>0&&FluxDispatcher&&typeof FluxDispatcher.dispatch==="function"){
      FluxDispatcher.dispatch(Object.assign({},rawAction,{
        type:"UPLOAD_ATTACHMENT_ADD_FILES",
        channelId:channelId,
        draftType:draftType||0,
        files:toVisible,
        showLargeMessageDialog:false,
        __bmqHandled:true
      }));
    }

    var totalQueued=currentVisible+toVisible.length+overflow.length;
    if(addedOverflow>0||overflow.length>0){
      var totalBatches=Math.ceil(totalQueued/cfg.batchSize);
      notify("info",totalQueued+" photos queued ("+totalBatches+" batches of "+cfg.batchSize+" on Send)");
    }
    return true;
  }

  if(api.flux&&typeof api.flux.interceptAction==="function"){
    var unAddFiles=api.flux.interceptAction("UPLOAD_ATTACHMENT_ADD_FILES",function(action){
      if(!action||action.__bmqHandled||!action.channelId||!Array.isArray(action.files)||action.files.length===0){
        return false;
      }
      return stageFilesForChannel(action.channelId,action.draftType||0,action.files,action);
    });
    if(typeof unAddFiles==="function")unpatches.push(unAddFiles);

    var unAddFile=api.flux.interceptAction("UPLOAD_ATTACHMENT_ADD_FILE",function(action){
      if(!action||action.__bmqHandled||!action.channelId||!action.file){
        return false;
      }
      return stageFilesForChannel(action.channelId,action.draftType||0,[action.file],action);
    });
    if(typeof unAddFile==="function")unpatches.push(unAddFile);

    var unClear=api.flux.interceptAction("UPLOAD_ATTACHMENT_CLEAR_ALL_FILES",function(action){
      if(!isClearingForSend&&action&&action.channelId){
        overflowByChannel.delete(action.channelId);
      }
      return false;
    });
    if(typeof unClear==="function")unpatches.push(unClear);
  }

  // Also patch AttachmentActions.addFiles / addFile directly as fallback if Flux interception wasn't hit
  if(AttachmentActions&&typeof AttachmentActions.addFiles==="function"){
    safePatch(p,"instead",AttachmentActions,"addFiles",function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      var payload=ctx.args[0];
      if(!payload||!Array.isArray(payload.files)||payload.files.length===0){
        return ctx.original.apply(ctx.self,ctx.args);
      }
      var intercepted=stageFilesForChannel(payload.channelId,payload.draftType||0,payload.files,payload);
      if(!intercepted){
        return ctx.original.apply(ctx.self,ctx.args);
      }
    });
  }

  if(AttachmentActions&&typeof AttachmentActions.addFile==="function"){
    safePatch(p,"instead",AttachmentActions,"addFile",function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      var payload=ctx.args[0];
      if(!payload||!payload.file){
        return ctx.original.apply(ctx.self,ctx.args);
      }
      var intercepted=stageFilesForChannel(payload.channelId,payload.draftType||0,[payload.file],payload);
      if(!intercepted){
        return ctx.original.apply(ctx.self,ctx.args);
      }
    });
  }

  // 4. Intercept Messages.sendMessage & Messages._sendMessage -> merge visible + overflow -> send in batches of 10!
  var Messages=(metro.api&&metro.api.Messages)||findByProps(metro,["sendMessage","receiveMessage"])||findByProps(metro,["_sendMessage","receiveMessage"]);

  function createSendPatch(){
    return function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      if(isDispatchingBatch||pluginStopped){
        return ctx.original.apply(ctx.self,ctx.args);
      }

      var channelId=ctx.args[0];
      var slot=findAttachmentSlot(ctx.args);
      var overflow=overflowByChannel.get(channelId)||[];
      var visibleItems=slot?slot.items:[];
      var cfg=getConfig();

      if(overflow.length===0&&visibleItems.length<=cfg.batchSize){
        return ctx.original.apply(ctx.self,ctx.args);
      }

      // Consume overflow atomically so Send + _sendMessage don't double-process
      overflowByChannel.delete(channelId);
      var allItems=visibleItems.concat(overflow);
      var baseMsg=(ctx.args[1]&&typeof ctx.args[1]==="object")?ctx.args[1]:{};
      var baseContent=typeof baseMsg.content==="string"?baseMsg.content:"";
      var baseOpts=slot?ctx.args[slot.argIndex]:(ctx.args[2]||{});
      var replyRef=(baseOpts&&baseOpts.messageReference)||(baseOpts&&baseOpts.replyOptions&&baseOpts.replyOptions.messageReference)||undefined;

      return runUnlimitedQueue(channelId,allItems,baseContent,replyRef,ctx.original,ctx.self,ctx.args,slot);
    };
  }

  if(Messages){
    if(typeof Messages.sendMessage==="function"){
      safePatch(p,"instead",Messages,"sendMessage",createSendPatch());
    }
    if(typeof Messages._sendMessage==="function"){
      safePatch(p,"instead",Messages,"_sendMessage",createSendPatch());
    }
  }

  // 5. Register /batch slash command for 1-tap full-screen unlimited native Photos picker!
  try{
    var cmds=scopedCommands||(api&&api.commands);
    if(cmds&&typeof cmds.register==="function"&&cmds.option&&api.i18n&&typeof api.i18n.createLocales==="function"){
      api.i18n.createLocales({
        BMQ_CMD_DESC:"Pick unlimited photos and send them automatically in groups of 10.",
        BMQ_CAPTION_DESC:"Optional text caption to include with your photo batches."
      });
      var unreg=cmds.register({
        batch:{
          description:"BMQ_CMD_DESC",
          options:{
            caption:cmds.option.string({description:"BMQ_CAPTION_DESC",required:false})
          },
          execute:function(opts,cmdCtx){
            var chId=(cmdCtx&&cmdCtx.channel&&cmdCtx.channel.id)||getSelectedChannelId(api,metro);
            var captionText=(opts&&typeof opts.caption==="string")?opts.caption:"";
            if(!chId){
              notify("error","Open a channel first to send a photo batch.");
              return;
            }
            if(!ImagePicker||typeof ImagePicker.launchImageLibraryAsync!=="function"){
              notify("error","Native photo picker unavailable on this Discord build.");
              return;
            }
            var cfgMax=getConfig().maxSelection;
            Promise.resolve(ImagePicker.launchImageLibraryAsync({
              includeBase64:false,
              mediaType:"mixed",
              selectionLimit:cfgMax>0?cfgMax:0
            })).then(function(res){
              if(!res||res.didCancel||!Array.isArray(res.assets)||res.assets.length===0)return;
              var items=res.assets.map(function(asset,idx){return toUploadItem(asset,idx);}).filter(Boolean);
              if(items.length===0)return;
              return runUnlimitedQueue(chId,items,captionText,undefined,null,null,null,null);
            }).catch(function(err){
              logError("/batch picker failed",err);
              notify("error","Picker error: "+(err&&err.message?err.message:"Failed"));
            });
          }
        }
      });
      if(typeof unreg==="function")unpatches.push(unreg);
    }
  }catch(err){
    logWarn("Skipping /batch command registration",err);
  }

  var startCfg=getConfig();
  notify("info","Batch Media Queue v"+"1.0.2"+" ready ("+(startCfg.maxSelection>0?"up to "+startCfg.maxSelection:"true unlimited")+" photos · /batch enabled)");
}

function stop(){
  pluginStopped=true;
  overflowByChannel.clear();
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
})(typeof unbound!=="undefined"?unbound:undefined,typeof patcher!=="undefined"?patcher:undefined,typeof logger!=="undefined"?logger:undefined,typeof commands!=="undefined"?commands:undefined)