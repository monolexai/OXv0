use std::{collections::BTreeMap,fs::{self,File,OpenOptions},io::{BufReader,BufWriter,Read,Seek,SeekFrom,Write},path::{Path,PathBuf}};
use serde::{Deserialize,Serialize};
use crate::Result;
thread_local! {static REMOTE:std::cell::Cell<bool>=const {std::cell::Cell::new(false)};}
pub(crate) fn with_remote<T>(enabled:bool,f:impl FnOnce()->T)->T {
    struct Reset(bool);impl Drop for Reset{fn drop(&mut self){REMOTE.with(|v|v.set(self.0));}}
    let _reset=Reset(REMOTE.with(|v|v.replace(enabled)));f()
}
#[derive(Default)]
pub(crate) struct Saved {record:Option<PathBuf>,unsaved:Option<String>}
impl Saved {
    pub(crate) fn complete(self,file:&File)->Option<String> {
        match &self.record {Some(record)=>complete(record,file).err().map(|e|e.to_string()),None=>self.unsaved}
    }
}
pub(crate) fn prepare(cwd:&Path,args:&serde_json::Value,path:&Path,before:Option<&[u8]>,after:&[u8])->Saved {
    use base64::Engine;
    let record=if REMOTE.with(|v|v.get()) {
        crate::tools::worker::checkpoint_exchange(&serde_json::json!({"checkpoint":"prepare",
            "before":before.map(|b|base64::engine::general_purpose::STANDARD.encode(b)),
            "after":base64::engine::general_purpose::STANDARD.encode(after)})).map(|()|Some(PathBuf::from("owner-checkpoint")))
    } else {record(cwd,args,path,before,after)};
    match record {Ok(record)=>Saved{record,unsaved:None},Err(e)=>Saved{record:None,unsaved:Some(e.to_string())}}
}

pub(crate) struct OwnerCheckpoint {cwd:PathBuf,args:serde_json::Value,path:PathBuf,record:Option<PathBuf>,prepared:bool,completed:bool}
impl OwnerCheckpoint {
    pub(crate) fn new(cwd:&Path,args:&serde_json::Value)->Result<Self>{
        let cwd=cwd.canonicalize()?;let path=crate::tools::paths::resolve(args["path"].as_str().ok_or("file path required")?,&cwd)?;
        Ok(Self{cwd,args:args.clone(),path,record:None,prepared:false,completed:false})
    }
    pub(crate) fn handle(&mut self,frame:&serde_json::Value)->Result<()> {
        use base64::Engine;
        if frame["checkpoint"]=="complete" {
            self.completed=true;
            return match self.record.take() {Some(record)=>complete(&record,&File::open(&self.path)?),None=>Ok(())};
        }
        self.prepared=true;
        let decode=|v:&serde_json::Value|->Result<Vec<u8>>{Ok(base64::engine::general_purpose::STANDARD.decode(v.as_str().ok_or("checkpoint bytes missing")?)?)};
        let before=if frame["before"].is_null(){None}else{Some(decode(&frame["before"])?)};
        self.record=record(&self.cwd,&self.args,&self.path,before.as_deref(),&decode(&frame["after"])?)?;
        Ok(())
    }
    pub(crate) fn outcome_unknown(&self)->bool{self.prepared&&!self.completed}
}
#[derive(Serialize,Deserialize)]
struct Effect {user:String,call:String,path:PathBuf,before:Option<Vec<u8>>,after:Vec<u8>}
#[derive(Serialize,Deserialize,PartialEq)]
enum Applied {Unix{device:u64,inode:u64},Windows{volume:u64,file_id:[u8;16]}}
fn file_identity(file:&File)->Result<Applied> {
    if !file.metadata()?.is_file(){return Err("rewind requires a regular file".into());}
    #[cfg(unix)] {
        use std::os::unix::fs::MetadataExt;
        let m=file.metadata()?;
        Ok(Applied::Unix{device:m.dev(),inode:m.ino()})
    }
    #[cfg(windows)] {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{GetFileInformationByHandleEx,FileIdInfo,FILE_ID_INFO};
        let mut id=FILE_ID_INFO::default();
        let ok=unsafe {GetFileInformationByHandleEx(file.as_raw_handle(),FileIdInfo,
            (&mut id as *mut FILE_ID_INFO).cast(),std::mem::size_of::<FILE_ID_INFO>() as u32)};
        if ok==0{return Err(std::io::Error::last_os_error().into());}
        Ok(Applied::Windows{volume:id.VolumeSerialNumber,file_id:id.FileId.Identifier})
    }
    #[cfg(not(any(unix,windows)))] {Err("rewind file identity unavailable on this platform".into())}
}
#[derive(Serialize,Deserialize)]
struct RestorePlan {source:Option<Vec<u8>>,target:Option<Vec<u8>>}
fn durable_json<T:Serialize>(path:&Path,value:&T)->Result<()> {
    no_links(path)?;let temp=path.with_extension(format!("pending-{}",uuid::Uuid::new_v4()));
    let mut options=OpenOptions::new();options.write(true).create_new(true);
    #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
    let mut file=BufWriter::new(options.open(&temp)?);serde_json::to_writer(&mut file,value)?;file.flush()?;file.get_ref().sync_all()?;
    drop(file);fs::rename(&temp,path)?;sync_dir(path.parent().unwrap())
}
fn complete(record:&Path,file:&File)->Result<()> {
    if REMOTE.with(|v|v.get()) {return crate::tools::worker::checkpoint_exchange(&serde_json::json!({"checkpoint":"complete"}));}
    durable_json(&record.with_extension("applied"),&file_identity(file)?)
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
fn resolved(path:&Path)->Result<PathBuf> {
    match path.canonicalize() {
        Err(e) if e.kind()==std::io::ErrorKind::NotFound=>Ok(path.parent().ok_or("file path has no folder")?.canonicalize()?.join(path.file_name().ok_or("file path has no name")?)),
        path=>Ok(path?),
    }
}
fn record(cwd:&Path,args:&serde_json::Value,path:&Path,before:Option<&[u8]>,after:&[u8])->Result<Option<PathBuf>> {
    let Some(context)=args.get("_ox_checkpoint") else{return Ok(None);};
    let session=context["session"].as_str().ok_or("snapshot session missing")?;
    let user=context["user"].as_str().ok_or("snapshot user missing")?;
    let call=context["call"].as_str().ok_or("snapshot call missing")?;
    let path=if no_links(path).is_ok(){path.to_path_buf()}else{resolved(path)?};let dir=directory(cwd,session)?;fs::create_dir_all(&dir)?;
    let stamp=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos();
    let target=dir.join(format!("{stamp:039}-{}.json",uuid::Uuid::new_v4()));
    durable_json(&target,&Effect{user:user.into(),call:call.into(),path,before:before.map(Vec::from),after:after.into()})?;
    Ok(Some(target))
}
fn sync_dir(path:&Path)->Result<()> {#[cfg(unix)] File::open(path)?.sync_all()?;Ok(())}
fn records(cwd:&Path,session:&str)->Result<Vec<(PathBuf,Effect)>> {
    let dir=directory(cwd,session)?;let listing=match fs::read_dir(&dir){Ok(v)=>v,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]),Err(e)=>return Err(e.into())};
    let mut paths=Vec::new();for row in listing{let Ok(row)=row else{continue;};let p=row.path();if p.extension().is_some_and(|s|s=="json"){paths.push(p);}}paths.sort();
    let mut rows=Vec::new();for p in paths{if no_links(&p).is_err(){continue;}let Ok(f)=File::open(&p) else{continue;};
        let Ok(e)=serde_json::from_reader::<_,Effect>(BufReader::new(f)) else{continue;};rows.push((p,e));}Ok(rows)
}
fn read(file:&mut File)->Result<Vec<u8>>{file.seek(SeekFrom::Start(0))?;let mut out=Vec::new();file.read_to_end(&mut out)?;Ok(out)}
fn identity(path:&Path,file:&File)->Result<()> {
    no_links(path)?;
    if file_identity(&File::open(path)?)?!=file_identity(file)? {return Err("rewind target identity changed".into());}
    Ok(())
}
pub struct Rewound {pub restored:Vec<String>,pub skipped:Vec<String>,pub unsaved:Vec<String>}
pub fn restore(cwd:&Path,session:&str,users:&[String],calls:&[(String,String)])->Result<Rewound> {
    let rows=records(cwd,session)?;
    let unsaved=calls.iter().filter(|(user,call)|!rows.iter().any(|(_,e)|e.user==*user&&e.call==*call)).map(|(_,call)|call.clone()).collect();
    let mut grouped:BTreeMap<PathBuf,Vec<(PathBuf,Effect)>>=BTreeMap::new();
    for (p,e) in rows{if users.contains(&e.user){grouped.entry(e.path.clone()).or_default().push((p,e));}}
    let mut restored=Vec::new();let mut skipped=Vec::new();
    for (path,effects) in grouped{match restore_file(cwd,session,&path,&effects){
        Ok(true)=>restored.push(path.display().to_string()),Ok(false)=>{},
        Err(e)=>skipped.push(format!("{}: {e}",path.display())),
    }}
    Ok(Rewound{restored,skipped,unsaved})
}
fn restore_file(cwd:&Path,session:&str,path:&Path,effects:&[(PathBuf,Effect)])->Result<bool> {
    let mut file=match OpenOptions::new().read(true).write(true).open(path){Ok(f)=>{identity(path,&f)?;f.try_lock()?;Some(f)},Err(e) if e.kind()==std::io::ErrorKind::NotFound=>None,Err(e)=>return Err(e.into())};
    let current=file.as_mut().map(read).transpose()?;
    let mut last_applied=None;
    for (record,_) in effects {let receipt=record.with_extension("applied");no_links(&receipt)?;
        let applied:Applied=serde_json::from_reader(File::open(&receipt).map_err(|e|format!("the edit was not confirmed: {e}"))?)?;
        if last_applied.as_ref().is_some_and(|prior|prior!=&applied){return Err("file replaced between edits".into());}last_applied=Some(applied);}
    if let Some(f)=&file{if Some(&file_identity(f)?)!=last_applied.as_ref(){return Err("file replaced after the edits".into());}}
    let effect_ids:Vec<_>=effects.iter().map(|(p,_)|p.clone()).collect();use sha2::Digest;
    let key=format!("{:x}",sha2::Sha256::digest(serde_json::to_vec(&effect_ids)?));
    let plan_path=directory(cwd,session)?.join(format!("{key}.restore-plan"));no_links(&plan_path)?;
    let done_path=plan_path.with_extension("restore-done");no_links(&done_path)?;let done=done_path.try_exists()?;
    let target=if plan_path.try_exists()? {let plan:RestorePlan=serde_json::from_reader(BufReader::new(File::open(&plan_path)?))?;
        if current!=plan.target&&(done||current!=plan.source){return Err("file changed after an earlier rewind".into());}
        plan.target
    } else {
        let mut target=current.clone();
        if target!=effects[0].1.before {for (_,e) in effects.iter().rev(){if target.as_deref()==Some(e.after.as_slice()){target=e.before.clone();}else if target!=e.before{return Err("file changed outside the edits".into());}}}
        durable_json(&plan_path,&RestorePlan{source:current.clone(),target:target.clone()})?;
        target
    };
    if target!=current {match target{Some(bytes)=>{if file.is_none(){file=Some(OpenOptions::new().read(true).write(true).create_new(true).open(path)?);}let f=file.as_mut().unwrap();identity(path,f)?;f.seek(SeekFrom::Start(0))?;f.write_all(&bytes)?;f.set_len(bytes.len() as u64)?;f.sync_all()?;},None=>{fs::remove_file(path)?;sync_dir(path.parent().unwrap())?;}}}
    if !done{durable_json(&done_path,&true)?;}
    Ok(!done)
}

