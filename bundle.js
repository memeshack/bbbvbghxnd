(function(scopedReact,scopedUnbound,scopedPatcher,scopedLogger,scopedCommands){"use strict";
var PLUGIN_ID="unbound.batch-media-queue";
var SHEET_KEY="bmq-swipe-picker-sheet";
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

function getReact(api){
  if(scopedReact&&typeof scopedReact.createElement==="function")return scopedReact;
  if(api&&api.metro&&api.metro.common&&api.metro.common.React)return api.metro.common.React;
  if(typeof window!=="undefined"&&window.React)return window.React;
  return null;
}

function getRN(api){
  if(api&&api.metro&&api.metro.common&&api.metro.common.ReactNative)return api.metro.common.ReactNative;
  if(typeof window!=="undefined"&&window.ReactNative)return window.ReactNative;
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
  var mime=src.mimeType||src.type||"image/jpeg";
  if(mime==="image"||mime==="ALAssetTypePhoto")mime="image/jpeg";
  if(mime==="video"||mime==="ALAssetTypeVideo")mime="video/mp4";
  return {
    id:src.id||uri,
    origin:typeof src.origin==="number"?src.origin:1,
    uri:uri,
    originalUri:src.originalUri||uri,
    mimeType:mime,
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

function findCameraRoll(metro,RN){
  var cr=findByProps(metro,["getPhotos","getAlbums"])||findByProps(metro,["getPhotos"]);
  if(cr&&typeof cr.getPhotos==="function")return cr;
  if(cr&&cr.CameraRoll&&typeof cr.CameraRoll.getPhotos==="function")return cr.CameraRoll;
  if(RN&&RN.CameraRoll&&typeof RN.CameraRoll.getPhotos==="function")return RN.CameraRoll;
  if(RN&&RN.NativeModules){
    var nm=RN.NativeModules.RNCCameraRoll||RN.NativeModules.CameraRollManager||RN.NativeModules.CameraRoll;
    if(nm&&typeof nm.getPhotos==="function")return nm;
  }
  return null;
}

function normalizeCameraRollEdge(edge,idx){
  var node=(edge&&edge.node)?edge.node:edge;
  var img=(node&&node.image)?node.image:node;
  if(!img||!img.uri)return null;
  var duration=img.playableDuration!=null?Number(img.playableDuration):0;
  var rawType=(node&&node.type)||img.type||"";
  var isVideo=duration>0||String(rawType).toLowerCase().indexOf("video")>=0;
  return {
    key:String(img.uri),
    uri:img.uri,
    filename:img.filename||img.fileName||("photo_"+(idx+1)+(isVideo?".mp4":".jpg")),
    mimeType:isVideo?"video/mp4":"image/jpeg",
    width:img.width,
    height:img.height,
    playableDuration:duration>0?duration:null,
    isVideo:isVideo
  };
}

function formatDuration(sec){
  if(!sec||!Number.isFinite(sec))return "";
  var total=Math.round(sec);
  var m=Math.floor(total/60);
  var s=total%60;
  return m+":"+(s<10?"0"+s:s);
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

function createSwipePickerComponent(React,RN,CameraRoll,ImagePicker,runUnlimitedQueue){
  var View=RN.View;
  var Text=RN.Text;
  var Image=RN.Image;
  var ScrollView=RN.ScrollView;
  var Pressable=RN.Pressable;
  var TextInput=RN.TextInput;
  var ActivityIndicator=RN.ActivityIndicator;
  var PanResponder=RN.PanResponder;
  var Dimensions=RN.Dimensions;
  var h=React.createElement;

  return function SwipePickerSheet(props){
    var channelId=props.channelId;
    var onClose=props.onClose;
    var cfg=getConfig();

    var win=Dimensions.get("window");
    var COLS=4;
    var GAP=2;
    var sheetHeight=Math.min(Math.round(win.height*0.86),760);
    var tileSize=Math.floor((win.width-GAP*(COLS+1))/COLS);
    var cellPitch=tileSize+GAP;

    var photosState=React.useState([]);
    var photos=photosState[0];
    var setPhotos=photosState[1];

    var loadingState=React.useState(true);
    var loading=loadingState[0];
    var setLoading=loadingState[1];

    var loadingMoreState=React.useState(false);
    var loadingMore=loadingMoreState[0];
    var setLoadingMore=loadingMoreState[1];

    var errorState=React.useState(null);
    var loadError=errorState[0];
    var setLoadError=errorState[1];

    var cursorRef=React.useRef(undefined);
    var hasNextRef=React.useRef(true);

    var selectedState=React.useState([]);
    var selectedKeys=selectedState[0];
    var setSelectedKeys=selectedState[1];
    var selectedRef=React.useRef([]);
    selectedRef.current=selectedKeys;

    var photosRef=React.useRef([]);
    photosRef.current=photos;

    var captionState=React.useState(props.initialCaption||"");
    var caption=captionState[0];
    var setCaption=captionState[1];

    var swipeLockState=React.useState(false);
    var swipeLock=swipeLockState[0];
    var setSwipeLock=swipeLockState[1];
    var swipeLockRef=React.useRef(false);
    swipeLockRef.current=swipeLock;

    var draggingState=React.useState(false);
    var isDragging=draggingState[0];
    var setIsDragging=draggingState[1];

    var scrollRef=React.useRef(null);
    var scrollYRef=React.useRef(0);
    var gridBoxRef=React.useRef({x:0,y:0,height:420});
    var gridViewRef=React.useRef(null);
    var autoScrollTimerRef=React.useRef(null);
    var lastTouchYRef=React.useRef(0);
    var lastTouchXRef=React.useRef(0);

    var dragRef=React.useRef({
      active:false,
      anchorIdx:-1,
      lastIdx:-1,
      mode:"select",
      baseKeys:[]
    });

    function stopAutoScroll(){
      if(autoScrollTimerRef.current){
        clearInterval(autoScrollTimerRef.current);
        autoScrollTimerRef.current=null;
      }
    }

    function loadPage(isInitial){
      if(!CameraRoll||typeof CameraRoll.getPhotos!=="function"){
        setLoading(false);
        setLoadError("Camera roll access is unavailable. Tap System Picker above.");
        return;
      }
      if(!isInitial&&(!hasNextRef.current||loadingMore))return;
      if(isInitial){setLoading(true);setLoadError(null);}
      else{setLoadingMore(true);}

      var opts={first:120,assetType:"All"};
      if(!isInitial&&cursorRef.current)opts.after=cursorRef.current;

      Promise.resolve(CameraRoll.getPhotos(opts)).then(function(res){
        var edges=(res&&Array.isArray(res.edges))?res.edges:[];
        var nextItems=[];
        for(var i=0;i<edges.length;i++){
          var norm=normalizeCameraRollEdge(edges[i],(isInitial?0:photosRef.current.length)+i);
          if(norm)nextItems.push(norm);
        }
        var pi=res&&res.page_info;
        cursorRef.current=pi&&pi.end_cursor?pi.end_cursor:undefined;
        hasNextRef.current=Boolean(pi&&pi.has_next_page&&cursorRef.current);

        setPhotos(function(prev){
          if(isInitial)return nextItems;
          var seen=new Set(prev.map(function(p){return p.key;}));
          var merged=prev.slice();
          for(var j=0;j<nextItems.length;j++){
            if(!seen.has(nextItems[j].key)){
              merged.push(nextItems[j]);
              seen.add(nextItems[j].key);
            }
          }
          return merged;
        });
      }).catch(function(err){
        setLoadError((err&&err.message)?err.message:"Unable to read photo library.");
      }).finally(function(){
        setLoading(false);
        setLoadingMore(false);
      });
    }

    React.useEffect(function(){
      loadPage(true);
      return function(){stopAutoScroll();};
    },[]);

    function measureGrid(){
      try{
        if(gridViewRef.current&&typeof gridViewRef.current.measureInWindow==="function"){
          gridViewRef.current.measureInWindow(function(x,y,_w,height){
            if(typeof y==="number"&&typeof height==="number"&&height>0){
              gridBoxRef.current={x:typeof x==="number"?x:0,y:y,height:height};
            }
          });
        }
      }catch(_){}
    }

    function indexFromPoint(pageX,pageY){
      var box=gridBoxRef.current;
      var localX=(pageX-(box.x||0))-GAP;
      var localY=(pageY-box.y)+scrollYRef.current-GAP;
      if(localY<0)return 0;
      var col=Math.max(0,Math.min(COLS-1,Math.floor(localX/cellPitch)));
      var row=Math.max(0,Math.floor(localY/cellPitch));
      var idx=row*COLS+col;
      var len=photosRef.current.length;
      if(len===0)return -1;
      return Math.max(0,Math.min(len-1,idx));
    }

    function applyRangeSelection(targetIdx){
      var d=dragRef.current;
      if(!d.active||d.anchorIdx<0||targetIdx<0||targetIdx===d.lastIdx)return;
      d.lastIdx=targetIdx;
      var start=Math.min(d.anchorIdx,targetIdx);
      var end=Math.max(d.anchorIdx,targetIdx);
      var list=photosRef.current;
      var maxCap=getConfig().maxSelection;
      var next=d.baseKeys.slice();
      var set=new Set(next);

      if(d.mode==="select"){
        for(var i=start;i<=end;i++){
          var key=list[i]&&list[i].key;
          if(!key||set.has(key))continue;
          if(maxCap>0&&next.length>=maxCap)break;
          next.push(key);
          set.add(key);
        }
      }else{
        var removeSet=new Set();
        for(var j=start;j<=end;j++){
          if(list[j])removeSet.add(list[j].key);
        }
        next=next.filter(function(k){return !removeSet.has(k);});
      }
      setSelectedKeys(next);
    }

    function beginDragAt(pageX,pageY){
      measureGrid();
      var idx=indexFromPoint(pageX,pageY);
      if(idx<0)return false;
      var item=photosRef.current[idx];
      if(!item)return false;
      var current=selectedRef.current;
      var already=current.indexOf(item.key)>=0;
      dragRef.current={
        active:true,
        anchorIdx:idx,
        lastIdx:-1,
        mode:already?"deselect":"select",
        baseKeys:current.slice()
      };
      setIsDragging(true);
      applyRangeSelection(idx);
      return true;
    }

    function updateAutoScroll(pageX,pageY){
      lastTouchXRef.current=pageX;
      lastTouchYRef.current=pageY;
      var box=gridBoxRef.current;
      var edgeZone=58;
      var topDist=pageY-box.y;
      var bottomDist=(box.y+box.height)-pageY;
      var delta=0;
      if(topDist<edgeZone&&topDist>-40)delta=-18;
      else if(bottomDist<edgeZone&&bottomDist>-40)delta=18;

      if(delta===0){
        stopAutoScroll();
        return;
      }
      if(!autoScrollTimerRef.current){
        autoScrollTimerRef.current=setInterval(function(){
          if(!dragRef.current.active){stopAutoScroll();return;}
          var curTop=lastTouchYRef.current-gridBoxRef.current.y;
          var curBot=(gridBoxRef.current.y+gridBoxRef.current.height)-lastTouchYRef.current;
          var step=curTop<edgeZone?-22:(curBot<edgeZone?22:0);
          if(step===0){stopAutoScroll();return;}
          var nextY=Math.max(0,scrollYRef.current+step);
          scrollYRef.current=nextY;
          if(scrollRef.current&&typeof scrollRef.current.scrollTo==="function"){
            scrollRef.current.scrollTo({y:nextY,animated:false});
          }
          var idx=indexFromPoint(lastTouchXRef.current,lastTouchYRef.current);
          applyRangeSelection(idx);
        },32);
      }
    }

    function endDrag(){
      dragRef.current.active=false;
      stopAutoScroll();
      setIsDragging(false);
    }

    var panResponder=React.useMemo(function(){
      return PanResponder.create({
        onStartShouldSetPanResponder:function(){return false;},
        onMoveShouldSetPanResponder:function(_evt,g){
          var ax=Math.abs(g.dx);
          var ay=Math.abs(g.dy);
          if(swipeLockRef.current)return ax>6||ay>6;
          // iOS Photos style: horizontal swipe immediately enters multi-select drag!
          return ax>10&&ax>ay*1.1;
        },
        onPanResponderGrant:function(evt){
          var ne=evt.nativeEvent;
          beginDragAt(ne.pageX,ne.pageY);
        },
        onPanResponderMove:function(evt){
          var ne=evt.nativeEvent;
          if(!dragRef.current.active){
            beginDragAt(ne.pageX,ne.pageY);
          }
          var idx=indexFromPoint(ne.pageX,ne.pageY);
          applyRangeSelection(idx);
          updateAutoScroll(ne.pageX,ne.pageY);
        },
        onPanResponderRelease:endDrag,
        onPanResponderTerminate:endDrag,
        onPanResponderTerminationRequest:function(){return false;}
      });
    },[]);

    function toggleSingle(key){
      if(dragRef.current.active)return;
      setSelectedKeys(function(prev){
        var pos=prev.indexOf(key);
        if(pos>=0)return prev.filter(function(k){return k!==key;});
        var maxCap=getConfig().maxSelection;
        if(maxCap>0&&prev.length>=maxCap)return prev;
        return prev.concat([key]);
      });
    }

    function openSystemPickerFallback(){
      if(typeof onClose==="function")onClose();
      if(!ImagePicker||typeof ImagePicker.launchImageLibraryAsync!=="function"){
        notify("error","System photo picker unavailable.");
        return;
      }
      var cfgMax=getConfig().maxSelection;
      Promise.resolve(ImagePicker.launchImageLibraryAsync({
        includeBase64:false,
        mediaType:"mixed",
        selectionLimit:cfgMax>0?cfgMax:0
      })).then(function(res){
        if(!res||res.didCancel||res.canceled||!Array.isArray(res.assets)||res.assets.length===0)return;
        var items=res.assets.map(function(asset,idx){return toUploadItem(asset,idx);}).filter(Boolean);
        if(items.length>0)return runUnlimitedQueue(channelId,items,caption,undefined,null,null,null,null);
      }).catch(function(err){
        notify("error","Picker error: "+(err&&err.message?err.message:"Failed"));
      });
    }

    function handleSendSelected(){
      if(selectedKeys.length===0)return;
      var byKey=new Map();
      for(var i=0;i<photos.length;i++)byKey.set(photos[i].key,photos[i]);
      var chosen=[];
      for(var j=0;j<selectedKeys.length;j++){
        var pItem=byKey.get(selectedKeys[j]);
        if(pItem)chosen.push(pItem);
      }
      if(chosen.length===0)return;
      if(typeof onClose==="function")onClose();
      runUnlimitedQueue(channelId,chosen,caption,undefined,null,null,null,null);
    }

    var selIndexMap=new Map();
    for(var s=0;s<selectedKeys.length;s++)selIndexMap.set(selectedKeys[s],s+1);
    var batchCount=selectedKeys.length>0?Math.ceil(selectedKeys.length/cfg.batchSize):0;

    return h(View,{style:{height:sheetHeight,backgroundColor:"#111214",borderTopLeftRadius:16,borderTopRightRadius:16,overflow:"hidden"}},
      // Top Bar
      h(View,{style:{flexDirection:"row",alignItems:"center",justifyContent:"space-between",paddingHorizontal:14,paddingVertical:12,borderBottomWidth:1,borderBottomColor:"#23252A"}},
        h(Pressable,{onPress:onClose,hitSlop:8},
          h(Text,{style:{color:"#B5BAC1",fontSize:14,fontWeight:"600"}},"Cancel")
        ),
        h(View,{style:{alignItems:"center"}},
          h(Text,{style:{color:"#FFFFFF",fontSize:15,fontWeight:"700"}},
            selectedKeys.length>0?(selectedKeys.length+" Selected · "+batchCount+(batchCount===1?" Batch":" Batches")):"Swipe to Select Photos"
          ),
          h(Text,{style:{color:"#949BA4",fontSize:11,marginTop:1}},
            swipeLock?"Drag anywhere to select · tap button to scroll":"Swipe sideways across photos to multi-select"
          )
        ),
        h(Pressable,{
          onPress:function(){setSwipeLock(function(v){return !v;});},
          style:{paddingHorizontal:10,paddingVertical:6,borderRadius:8,backgroundColor:swipeLock?"#5865F2":"#26282F"}
        },
          h(Text,{style:{color:"#FFFFFF",fontSize:12,fontWeight:"600"}},swipeLock?"Swipe ON":"Swipe")
        )
      ),

      // Secondary Utility Row
      h(View,{style:{flexDirection:"row",alignItems:"center",justifyContent:"space-between",paddingHorizontal:14,paddingVertical:8,backgroundColor:"#16181D",borderBottomWidth:1,borderBottomColor:"#23252A"}},
        h(View,{style:{flexDirection:"row",alignItems:"center",gap:12}},
          h(Pressable,{
            onPress:function(){
              var cap=getConfig().maxSelection;
              var all=photos.map(function(p){return p.key;});
              setSelectedKeys(cap>0?all.slice(0,cap):all);
            }
          },
            h(Text,{style:{color:"#94A3B8",fontSize:12,fontWeight:"600"}},"Select Loaded ("+photos.length+")")
          ),
          selectedKeys.length>0?h(Pressable,{onPress:function(){setSelectedKeys([]);}},
            h(Text,{style:{color:"#F87171",fontSize:12,fontWeight:"600"}},"Clear")
          ):null
        ),
        h(Pressable,{onPress:openSystemPickerFallback},
          h(Text,{style:{color:"#818CF8",fontSize:12,fontWeight:"600"}},"System Picker")
        )
      ),

      // Main Swipe-to-Select Grid
      h(View,Object.assign({
        ref:gridViewRef,
        onLayout:measureGrid,
        style:{flex:1,backgroundColor:"#0B0C0E"}
      },panResponder.panHandlers),
        loading
          ?h(View,{style:{flex:1,alignItems:"center",justifyContent:"center",gap:10}},
              h(ActivityIndicator,{color:"#5865F2",size:"large"}),
              h(Text,{style:{color:"#949BA4",fontSize:13}},"Loading your photo library...")
            )
          :loadError&&photos.length===0
            ?h(View,{style:{flex:1,alignItems:"center",justifyContent:"center",padding:24}},
                h(Text,{style:{color:"#E2E8F0",fontSize:14,textAlign:"center"}},loadError),
                h(Pressable,{onPress:openSystemPickerFallback,style:{marginTop:14,backgroundColor:"#5865F2",paddingHorizontal:16,paddingVertical:10,borderRadius:8}},
                  h(Text,{style:{color:"#FFFFFF",fontSize:13,fontWeight:"600"}},"Open System Picker")
                )
              )
            :h(ScrollView,{
                ref:scrollRef,
                scrollEnabled:!swipeLock&&!isDragging,
                scrollEventThrottle:16,
                onScroll:function(e){
                  var ne=e.nativeEvent;
                  scrollYRef.current=ne.contentOffset.y;
                  if(hasNextRef.current&&!loadingMore&&(ne.contentOffset.y+ne.layoutMeasurement.height>ne.contentSize.height-500)){
                    loadPage(false);
                  }
                },
                contentContainerStyle:{paddingLeft:GAP,paddingTop:GAP,paddingBottom:24}
              },
                h(View,{style:{flexDirection:"row",flexWrap:"wrap"}},
                  photos.map(function(photo){
                    var order=selIndexMap.get(photo.key);
                    var isSel=order!==undefined;
                    return h(Pressable,{
                      key:photo.key,
                      onPress:function(){toggleSingle(photo.key);},
                      style:{
                        width:tileSize,
                        height:tileSize,
                        marginRight:GAP,
                        marginBottom:GAP,
                        backgroundColor:"#1E2028",
                        overflow:"hidden",
                        borderWidth:isSel?2.5:0,
                        borderColor:"#5865F2"
                      }
                    },
                      h(Image,{source:{uri:photo.uri},resizeMode:"cover",style:{width:"100%",height:"100%"}}),
                      isSel?h(View,{style:{position:"absolute",top:0,left:0,right:0,bottom:0,backgroundColor:"rgba(88,101,242,0.22)"}}):null,
                      h(View,{style:{
                        position:"absolute",
                        top:5,
                        right:5,
                        minWidth:22,
                        height:22,
                        borderRadius:11,
                        paddingHorizontal:5,
                        alignItems:"center",
                        justifyContent:"center",
                        backgroundColor:isSel?"#5865F2":"rgba(0,0,0,0.45)",
                        borderWidth:1.5,
                        borderColor:isSel?"#FFFFFF":"rgba(255,255,255,0.75)"
                      }},
                        isSel?h(Text,{style:{color:"#FFFFFF",fontSize:11,fontWeight:"700"}},String(order)):null
                      ),
                      photo.isVideo?h(View,{style:{position:"absolute",bottom:4,right:4,backgroundColor:"rgba(0,0,0,0.7)",paddingHorizontal:5,paddingVertical:1,borderRadius:4}},
                        h(Text,{style:{color:"#FFFFFF",fontSize:10,fontWeight:"600"}},formatDuration(photo.playableDuration)||"VID")
                      ):null
                    );
                  })
                ),
                hasNextRef.current?h(Pressable,{
                  onPress:function(){loadPage(false);},
                  style:{marginTop:10,alignSelf:"center",paddingHorizontal:16,paddingVertical:8,borderRadius:8,backgroundColor:"#1E2028"}
                },
                  h(Text,{style:{color:"#CBD5E1",fontSize:12,fontWeight:"600"}},loadingMore?"Loading more...":"Load More Photos")
                ):null
              )
      ),

      // Bottom Caption + Send Bar
      h(View,{style:{paddingHorizontal:14,paddingTop:10,paddingBottom:20,borderTopWidth:1,borderTopColor:"#23252A",backgroundColor:"#111214",gap:10}},
        h(TextInput,{
          value:caption,
          onChangeText:setCaption,
          placeholder:"Optional caption for batch...",
          placeholderTextColor:"#64748B",
          style:{backgroundColor:"#1B1D23",color:"#FFFFFF",borderRadius:10,paddingHorizontal:12,paddingVertical:9,fontSize:14,borderWidth:1,borderColor:"#2B2E38"}
        }),
        h(Pressable,{
          disabled:selectedKeys.length===0,
          onPress:handleSendSelected,
          style:{
            backgroundColor:selectedKeys.length>0?"#5865F2":"#2B2E38",
            paddingVertical:12,
            borderRadius:10,
            alignItems:"center",
            justifyContent:"center"
          }
        },
          h(Text,{style:{color:selectedKeys.length>0?"#FFFFFF":"#72767D",fontSize:15,fontWeight:"700"}},
            selectedKeys.length>0
              ?("Send "+selectedKeys.length+" "+(selectedKeys.length===1?"Photo":"Photos")+" ("+batchCount+" "+(batchCount===1?"Batch":"Batches")+")")
              :"Select photos to send"
          )
        )
      )
    );
  };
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

  var ReactLib=getReact(api);
  var RN=getRN(api);
  var REST=(metro.common&&metro.common.REST)||findByProps(metro,["post","patch","get"]);
  var CloudUploader=findByProps(metro,["CloudUpload"]);
  var ImagePicker=findByProps(metro,["launchImageLibraryAsync"]);
  var CameraRoll=findCameraRoll(metro,RN);
  var ActionSheets=(metro.api&&metro.api.ActionSheets)||findByProps(metro,["openLazy","hideActionSheet"]);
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

  // 1. Lift Discord's client-side MAX_UPLOAD_COUNT / MAX_ATTACHMENTS constants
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

  // 2. Force selectionLimit: 0 (true unlimited) on Discord's native Photos picker
  if(ImagePicker&&typeof ImagePicker.launchImageLibraryAsync==="function"){
    safePatch(p,"before",ImagePicker,"launchImageLibraryAsync",function(a){
      var ctx=normalizePatchContext(a,null,this);
      var opts=ctx.args[0];
      if(opts&&typeof opts==="object"){
        var cfgMax=getConfig().maxSelection;
        opts.selectionLimit=cfgMax>0?cfgMax:0;
      }
    });
  }

  // 3. Overflow staging: keeps Discord's native store at <= 9 so the in-app gallery never locks at 10
  function stageFilesForChannel(channelId,draftType,incomingFiles,rawAction){
    var cfg=getConfig();
    var currentVisible=getStagedCount(api,metro,channelId,draftType);
    var overflow=overflowByChannel.get(channelId)||[];
    var roomInVisible=Math.max(0,MAX_VISIBLE_SLOTS-currentVisible);

    if(incomingFiles.length<=roomInVisible&&overflow.length===0){
      return false;
    }

    var toVisible=incomingFiles.slice(0,roomInVisible);
    var toOverflow=incomingFiles.slice(roomInVisible);
    var existingKeys=new Set(overflow.map(fileKeyOf));
    var addedOverflow=0;
    for(var i=0;i<toOverflow.length;i++){
      var item=toOverflow[i];
      var key=fileKeyOf(item);
      if(cfg.maxSelection>0&&(currentVisible+toVisible.length+overflow.length)>=cfg.maxSelection)break;
      if(key&&existingKeys.has(key))continue;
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
      if(!action||action.__bmqHandled||!action.channelId||!Array.isArray(action.files)||action.files.length===0)return false;
      return stageFilesForChannel(action.channelId,action.draftType||0,action.files,action);
    });
    if(typeof unAddFiles==="function")unpatches.push(unAddFiles);

    var unAddFile=api.flux.interceptAction("UPLOAD_ATTACHMENT_ADD_FILE",function(action){
      if(!action||action.__bmqHandled||!action.channelId||!action.file)return false;
      return stageFilesForChannel(action.channelId,action.draftType||0,[action.file],action);
    });
    if(typeof unAddFile==="function")unpatches.push(unAddFile);

    var unClear=api.flux.interceptAction("UPLOAD_ATTACHMENT_CLEAR_ALL_FILES",function(action){
      if(!isClearingForSend&&action&&action.channelId)overflowByChannel.delete(action.channelId);
      return false;
    });
    if(typeof unClear==="function")unpatches.push(unClear);
  }

  if(AttachmentActions&&typeof AttachmentActions.addFiles==="function"){
    safePatch(p,"instead",AttachmentActions,"addFiles",function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      var payload=ctx.args[0];
      if(!payload||!Array.isArray(payload.files)||payload.files.length===0)return ctx.original.apply(ctx.self,ctx.args);
      if(!stageFilesForChannel(payload.channelId,payload.draftType||0,payload.files,payload)){
        return ctx.original.apply(ctx.self,ctx.args);
      }
    });
  }

  if(AttachmentActions&&typeof AttachmentActions.addFile==="function"){
    safePatch(p,"instead",AttachmentActions,"addFile",function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      var payload=ctx.args[0];
      if(!payload||!payload.file)return ctx.original.apply(ctx.self,ctx.args);
      if(!stageFilesForChannel(payload.channelId,payload.draftType||0,[payload.file],payload)){
        return ctx.original.apply(ctx.self,ctx.args);
      }
    });
  }

  // 4. Intercept Messages.sendMessage & Messages._sendMessage -> send visible + overflow in batches of 10
  var Messages=(metro.api&&metro.api.Messages)||findByProps(metro,["sendMessage","receiveMessage"])||findByProps(metro,["_sendMessage","receiveMessage"]);
  function createSendPatch(){
    return function(a,b){
      var ctx=normalizePatchContext(a,b,this);
      if(isDispatchingBatch||pluginStopped)return ctx.original.apply(ctx.self,ctx.args);

      var channelId=ctx.args[0];
      var slot=findAttachmentSlot(ctx.args);
      var overflow=overflowByChannel.get(channelId)||[];
      var visibleItems=slot?slot.items:[];
      var cfg=getConfig();

      if(overflow.length===0&&visibleItems.length<=cfg.batchSize){
        return ctx.original.apply(ctx.self,ctx.args);
      }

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
    if(typeof Messages.sendMessage==="function")safePatch(p,"instead",Messages,"sendMessage",createSendPatch());
    if(typeof Messages._sendMessage==="function")safePatch(p,"instead",Messages,"_sendMessage",createSendPatch());
  }

  // 5. Register /batch slash command -> opens custom iOS Photos-style Swipe-to-Select gallery sheet!
  var SwipePickerSheet=(ReactLib&&RN&&RN.PanResponder)?createSwipePickerComponent(ReactLib,RN,CameraRoll,ImagePicker,runUnlimitedQueue):null;

  try{
    var cmds=scopedCommands||(api&&api.commands);
    if(cmds&&typeof cmds.register==="function"&&cmds.option&&api.i18n&&typeof api.i18n.createLocales==="function"){
      api.i18n.createLocales({
        BMQ_CMD_DESC:"Swipe-select unlimited photos like iOS Photos and send in batches of 10.",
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
            if(SwipePickerSheet&&ActionSheets&&typeof ActionSheets.openLazy==="function"&&CameraRoll){
              ActionSheets.openLazy(Promise.resolve({default:SwipePickerSheet}),SHEET_KEY,{
                channelId:chId,
                initialCaption:captionText,
                onClose:function(){
                  try{ActionSheets.hideActionSheet(SHEET_KEY);}catch(_){}
                }
              });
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
              if(!res||res.didCancel||res.canceled||!Array.isArray(res.assets)||res.assets.length===0)return;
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
  notify("info","Batch Media Queue v"+"1.0.3"+" ready ("+(startCfg.maxSelection>0?"up to "+startCfg.maxSelection:"true unlimited")+" · /batch swipe picker)");
}

function stop(){
  pluginStopped=true;
  overflowByChannel.clear();
  activeQueues.forEach(function(t){t.cancelled=true;});
  activeQueues.clear();
  try{
    var api=getUnbound();
    var sheets=api&&api.metro&&api.metro.api&&api.metro.api.ActionSheets;
    if(sheets&&typeof sheets.hideActionSheet==="function")sheets.hideActionSheet(SHEET_KEY);
  }catch(_){}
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
})(typeof React!=="undefined"?React:undefined,typeof unbound!=="undefined"?unbound:undefined,typeof patcher!=="undefined"?patcher:undefined,typeof logger!=="undefined"?logger:undefined,typeof commands!=="undefined"?commands:undefined)