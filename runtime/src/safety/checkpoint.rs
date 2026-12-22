use std::{collections::BTreeMap,fs::{self,File,OpenOptions},io::{Read,Seek,SeekFrom,Write},path::{Path,PathBuf}};
use serde::{Deserialize,Serialize};
use crate::Result;
const MAX:usize=8*1024*1024;
thread_local! {static REMOTE:std::cell::Cell<bool>=const {std::cell::Cell::new(false)};}
pub(crate) fn with_remote<T>(enabled:bool,f:impl FnOnce()->T)->T {
    struct Reset(bool);impl Drop for Reset{fn drop(&mut self){REMOTE.with(|v|v.set(self.0));}}
    let _reset=Reset(REMOTE.with(|v|v.replace(enabled)));f()
}
pub(crate) fn enabled(args:&serde_json::Value)->bool {REMOTE.with(|v|v.get())||args.get("_ox_checkpoint").is_some()}
pub(crate) fn prepare(cwd:&Path,args:&serde_json::Value,path:&Path,before:Option<&[u8]>,after:&[u8],file:Option<&File>)->Result<Option<PathBuf>> {
    if !REMOTE.with(|v|v.get()){return record(cwd,args,path,before,after);}
    use base64::Engine;
    if after.len()>MAX||before.is_some_and(|b|b.len()>MAX){return Err("checkpoint bytes exceed bound".into());}
    let identity=file.map(file_identity).transpose()?;
    crate::tools::worker::checkpoint_exchange(&serde_json::json!({"checkpoint":"prepare","path":path,
        "before":before.map(|b|base64::engine::general_purpose::STANDARD.encode(b)),
        "after":base64::engine::general_purpose::STANDARD.encode(after),"identity":identity}))?;
    if let Some(file)=file {self::identity(path,file)?;}
    Ok(Some(PathBuf::from("owner-checkpoint")))
}

pub(crate) struct OwnerCheckpoint {cwd:PathBuf,args:serde_json::Value,path:PathBuf,record:Option<PathBuf>,before_identity:Option<Applied>,prepared:bool,completed:bool}
impl OwnerCheckpoint {
    pub(crate) fn new(cwd:&Path,args:&serde_json::Value)->Result<Self>{
        let context=args.get("_ox_checkpoint").ok_or("missing admitted checkpoint identity")?;
        for field in ["session","user","call"]{if context[field].as_str().is_none_or(str::is_empty){return Err("invalid admitted checkpoint identity".into());}}
        let cwd=cwd.canonicalize()?;let path=crate::tools::paths::resolve(args["path"].as_str().ok_or("missing admitted path")?,&cwd)?;
        if !path.starts_with(&cwd)||path.starts_with(cwd.join(".ox"))||path.starts_with(cwd.join(".git")){return Err("checkpoint target outside delegated workspace".into());}
        Ok(Self{cwd,args:args.clone(),path,record:None,before_identity:None,prepared:false,completed:false})
    }
    pub(crate) fn handle(&mut self,frame:&serde_json::Value)->Result<()> {
        use base64::Engine;
        match frame["checkpoint"].as_str(){
            Some("prepare") if !self.prepared=>{
                if frame["path"].as_str()!=self.path.to_str(){return Err("checkpoint target does not match admitted path".into());}
                let decode=|v:&serde_json::Value|->Result<Vec<u8>>{let s=v.as_str().ok_or("checkpoint bytes missing")?;if s.len()>MAX.div_ceil(3)*4{return Err("checkpoint encoding exceeds bound".into());}let b=base64::engine::general_purpose::STANDARD.decode(s)?;if b.len()>MAX{return Err("checkpoint exceeds bound".into());}Ok(b)};
                let before=if frame["before"].is_null(){None}else{Some(decode(&frame["before"]) ?)};let after=decode(&frame["after"])?;
                no_links(&self.path)?;
                let observed=match File::open(&self.path){Ok(file)=>Some(file_identity(&file)?),Err(e) if e.kind()==std::io::ErrorKind::NotFound=>None,Err(e)=>return Err(e.into())};
                let supplied:Option<Applied>=serde_json::from_value(frame["identity"].clone())?;
                if observed!=supplied{return Err("checkpoint preimage or held identity changed".into());}
                if let Some(content)=self.args.get("content").and_then(|v|v.as_str()){if content.as_bytes()!=after{return Err("checkpoint content differs from admitted write".into());}}
                self.record=record(&self.cwd,&self.args,&self.path,before.as_deref(),&after)?;
                self.before_identity=supplied;self.prepared=true;Ok(())
            }
            Some("complete") if self.prepared&&!self.completed=>{
                no_links(&self.path)?;let file=File::open(&self.path)?;let observed=file_identity(&file)?;
                let supplied:Applied=serde_json::from_value(frame["identity"].clone())?;
                if observed!=supplied||self.before_identity.as_ref().is_some_and(|id|*id!=observed){return Err("checkpoint completion identity or bytes changed".into());}
                complete(self.record.as_deref(),&file)?;self.completed=true;Ok(())
            }
            _=>Ok(()),
        }
    }
    pub(crate) fn finished(&self)->bool{self.completed}
    pub(crate) fn effect_possible(&self)->bool{self.prepared}
}
#[derive(Serialize,Deserialize)]
struct Effect {user:String,call:String,path:PathBuf,before:Option<Vec<u8>>,after:Vec<u8>}
#[derive(Serialize,Deserialize,PartialEq)]
enum Applied {Unix{device:u64,inode:u64},Windows{volume:u64,file_id:[u8;16]}}
fn file_identity(file:&File)->Result<Applied> {
    if !file.metadata()?.is_file(){return Err("rewind requires a regular file".into());}
    #[cfg(unix)] {
        use std::os::unix::fs::MetadataExt;
        let m=file.metadata()?;if m.nlink()!=1{return Err("rewind refuses hard-linked files".into());}
        Ok(Applied::Unix{device:m.dev(),inode:m.ino()})
    }
    #[cfg(windows)] {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{GetFileInformationByHandleEx,FileIdInfo,FileStandardInfo,FILE_ID_INFO,FILE_STANDARD_INFO};
        let mut id=FILE_ID_INFO::default();let mut standard=FILE_STANDARD_INFO::default();
        let ok=unsafe {GetFileInformationByHandleEx(file.as_raw_handle(),FileIdInfo,
            (&mut id as *mut FILE_ID_INFO).cast(),std::mem::size_of::<FILE_ID_INFO>() as u32)};
        if ok==0{return Err(std::io::Error::last_os_error().into());}
        let ok=unsafe {GetFileInformationByHandleEx(file.as_raw_handle(),FileStandardInfo,
            (&mut standard as *mut FILE_STANDARD_INFO).cast(),std::mem::size_of::<FILE_STANDARD_INFO>() as u32)};
        if ok==0{return Err(std::io::Error::last_os_error().into());}
        if standard.NumberOfLinks!=1||standard.Directory||standard.DeletePending{return Err("rewind requires a live single-link regular file".into());}
        Ok(Applied::Windows{volume:id.VolumeSerialNumber,file_id:id.FileId.Identifier})
    }
    #[cfg(not(any(unix,windows)))] {Err("rewind file identity unavailable on this platform".into())}
}
#[derive(Serialize,Deserialize)]
struct RestorePlan {effects:Vec<PathBuf>,source:Option<Vec<u8>>,target:Option<Vec<u8>>}
fn durable_json<T:Serialize>(path:&Path,value:&T)->Result<()> {
    no_links(path)?;let temp=path.with_extension(format!("pending-{}",uuid::Uuid::new_v4()));
    let mut options=OpenOptions::new();options.write(true).create_new(true);
    #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
    let mut file=options.open(&temp)?;serde_json::to_writer(&mut file,value)?;file.sync_all()?;
    fs::hard_link(&temp,path)?;sync_dir(path.parent().unwrap())?;fs::remove_file(temp)?;Ok(())
}
pub fn complete(record:Option<&Path>,file:&File)->Result<()> {
    let Some(record)=record else{return Ok(());};
    let applied=file_identity(file)?;
    if REMOTE.with(|v|v.get()) {return crate::tools::worker::checkpoint_exchange(&serde_json::json!({"checkpoint":"complete","identity":applied}));}
    durable_json(&record.with_extension("applied"),&applied)
        .map_err(|e|format!("file was written but applied receipt failed; rewind unavailable: {e}").into())
}
pub fn snapshot_dir(cwd:&Path,session:&str)->PathBuf {cwd.join(".ox").join("snapshots").join(session)}
fn directory(cwd:&Path,session:&str)->Result<PathBuf> {
    if session.is_empty() || session.contains(['/', '\\']) || session=="." || session==".." {return Err("invalid snapshot session".into());}
    let dir=snapshot_dir(cwd,session);no_links(&dir)?;Ok(dir)
}
fn no_links(path:&Path)->Result<()> {
    if !path.is_absolute(){return Err("snapshot path must be absolute".into());}
    let mut prefix=PathBuf::new();
    for c in path.components(){if matches!(c,std::path::Component::ParentDir){return Err("snapshot parent traversal refused".into());}prefix.push(c);
        if matches!(c,std::path::Component::Prefix(_)){continue;}
        match fs::symlink_metadata(&prefix){Ok(m) if m.file_type().is_symlink()=>return Err("snapshot symlink refused".into()),Ok(m)=>{
            #[cfg(windows)] {use std::os::windows::fs::MetadataExt;use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                if m.file_attributes()&FILE_ATTRIBUTE_REPARSE_POINT!=0{return Err("snapshot reparse point refused".into());}}
            #[cfg(not(windows))] let _=m;
        },Err(e) if e.kind()==std::io::ErrorKind::NotFound=>{},Err(e)=>return Err(format!("snapshot path metadata {}: {e}",prefix.display()).into())}
    }Ok(())
}
pub fn record(cwd:&Path,args:&serde_json::Value,path:&Path,before:Option<&[u8]>,after:&[u8])->Result<Option<PathBuf>> {
    let Some(context)=args.get("_ox_checkpoint") else{return Ok(None);};
    let session=context["session"].as_str().ok_or("snapshot session missing")?;
    let user=context["user"].as_str().ok_or("snapshot user missing")?;
    let call=context["call"].as_str().ok_or("snapshot call missing")?;
    if user.is_empty()||call.is_empty()||after.len()>MAX||before.is_some_and(|b|b.len()>MAX){return Err("invalid snapshot identity or size".into());}
    no_links(path)?;let dir=directory(cwd,session)?;fs::create_dir_all(&dir)?;
    let stamp=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos();
    let target=dir.join(format!("{stamp:039}-{}.json",uuid::Uuid::new_v4()));
    durable_json(&target,&Effect{user:user.into(),call:call.into(),path:path.into(),before:before.map(Vec::from),after:after.into()})?;
    Ok(Some(target))
}
fn sync_dir(path:&Path)->Result<()> {#[cfg(unix)] File::open(path)?.sync_all()?;Ok(())}
fn records(cwd:&Path,session:&str)->Result<Vec<(PathBuf,Effect)>> {
    let dir=directory(cwd,session)?;let listing=match fs::read_dir(&dir){Ok(v)=>v,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]),Err(e)=>return Err(e.into())};
    let mut paths=Vec::new();for row in listing{let Ok(row)=row else{continue;};let p=row.path();if p.extension().is_some_and(|s|s=="json"){paths.push(p);}}paths.sort();
    let mut rows=Vec::new();for p in paths{if no_links(&p).is_err(){continue;}let Ok(f)=File::open(&p) else{continue;};if f.metadata().map_or(true,|m|m.len()>(MAX*9) as u64){continue;}
        let Ok(e)=serde_json::from_reader::<_,Effect>(f) else{continue;};if e.after.len()>MAX||e.before.as_ref().is_some_and(|b|b.len()>MAX){continue;}rows.push((p,e));}Ok(rows)
}
pub fn has_coverage(cwd:&Path,session:&str,user:&str,calls:&[String])->Result<bool>{if calls.is_empty(){return Ok(true);}let rows=records(cwd,session)?;Ok(calls.iter().all(|c|rows.iter().any(|(_,e)|e.user==user&&e.call==*c)))}
fn read(file:&mut File)->Result<Vec<u8>>{file.seek(SeekFrom::Start(0))?;let mut out=Vec::new();file.take((MAX+1) as u64).read_to_end(&mut out)?;if out.len()>MAX{return Err("snapshot file exceeds bound".into());}Ok(out)}
fn identity(path:&Path,file:&File)->Result<()> {
    no_links(path)?;
    if file_identity(&File::open(path)?)?!=file_identity(file)? {return Err("rewind target identity changed".into());}
    Ok(())
}
pub fn restore(cwd:&Path,session:&str,users:&[String])->Result<Vec<String>> {
    restore_checked(cwd,session,users,||Ok(()))
}
fn restore_checked(cwd:&Path,session:&str,users:&[String],mut after_file:impl FnMut()->Result<()>)->Result<Vec<String>> {
    let mut grouped:BTreeMap<PathBuf,Vec<(PathBuf,Effect)>>=BTreeMap::new();
    for (p,e) in records(cwd,session)?{if users.contains(&e.user){grouped.entry(e.path.clone()).or_default().push((p,e));}}
    let mut plans=Vec::new();
    for (path,effects) in grouped{no_links(&path)?;
        let mut file=match OpenOptions::new().read(true).write(true).open(&path){Ok(f)=>{identity(&path,&f)?;f.try_lock()?;Some(f)},Err(e) if e.kind()==std::io::ErrorKind::NotFound=>None,Err(e)=>return Err(e.into())};
        let current=file.as_mut().map(read).transpose()?;
        let mut last_applied=None;
        for (record,_) in &effects {let receipt=record.with_extension("applied");no_links(&receipt)?;
            let applied:Applied=serde_json::from_reader(File::open(&receipt).map_err(|e|format!("rewind unavailable: missing applied receipt: {e}"))?)?;
            if last_applied.as_ref().is_some_and(|prior|prior!=&applied){return Err("rewind conflict: file identity changed between tracked effects".into());}last_applied=Some(applied);}
        if let Some(f)=&file{if Some(&file_identity(f)?)!=last_applied.as_ref(){return Err("rewind conflict: file replaced outside tracked effects".into());}}
        let effect_ids:Vec<_>=effects.iter().map(|(p,_)|p.clone()).collect();use sha2::Digest;
        let key=format!("{:x}",sha2::Sha256::digest(serde_json::to_vec(&effect_ids)?));
        let plan_path=directory(cwd,session)?.join(format!("{key}.restore-plan"));no_links(&plan_path)?;
        let done_path=plan_path.with_extension("restore-done");no_links(&done_path)?;let done=done_path.try_exists()?;
        if plan_path.try_exists()? {let plan:RestorePlan=serde_json::from_reader(File::open(&plan_path)?)?;
            if plan.effects!=effect_ids||(current!=plan.target&&(done||current!=plan.source)){return Err("rewind conflict: file differs from durable restore plan".into());}
            plans.push((path,plan_path,file,current,plan.target,done));continue;}
        let mut target=current.clone();
        if target!=effects[0].1.before {for (_,e) in effects.iter().rev(){if target.as_deref()==Some(e.after.as_slice()){target=e.before.clone();}else if target!=e.before{return Err(format!("rewind conflict: {} changed outside tracked file tools",path.display()).into());}}}
        durable_json(&plan_path,&RestorePlan{effects:effect_ids,source:current.clone(),target:target.clone()})?;
        plans.push((path,plan_path,file,current,target,false));
    }
    let mut restored=Vec::new();
    for (path,plan_path,mut file,current,target,done) in plans {
        if file.as_mut().map(read).transpose()?!=current{return Err("rewind conflict after preflight; some files may already be restored".into());}
        if let Some(f)=&file{identity(&path,f)?;}
        if target!=current {match target{Some(bytes)=>{if file.is_none(){file=Some(OpenOptions::new().read(true).write(true).create_new(true).open(&path)?);}let f=file.as_mut().unwrap();identity(&path,f)?;f.seek(SeekFrom::Start(0))?;f.write_all(&bytes)?;f.set_len(bytes.len() as u64)?;f.sync_all()?;},None=>{fs::remove_file(&path)?;sync_dir(path.parent().unwrap())?;}}}
        if !done{after_file()?;durable_json(&plan_path.with_extension("restore-done"),&true)?;restored.push(path.display().to_string());}
    }Ok(restored)
}

