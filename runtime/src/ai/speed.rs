use std::{collections::BTreeMap,sync::{LazyLock,Mutex},path::Path,io::{Read,Write}};
use serde_json::{json,Value};
use std::{collections::VecDeque, path::PathBuf, sync::{mpsc, Arc}, thread};
#[derive(Default,serde::Serialize,serde::Deserialize)]
struct Sample { count:f64, output_tokens:f64, duration_ms:f64, ttft_count:f64,ttft_ms:f64,observations:u64 }
#[derive(Clone,Debug,PartialEq,Eq,PartialOrd,Ord,serde::Serialize,serde::Deserialize)]
struct Key {provider:String,model:String,tier:Option<String>}
#[derive(Clone,Debug)]
pub struct Timing {
    pub provider:String,pub model:String,pub tier:Option<String>,pub ttft_ms:Option<u64>,pub elapsed_ms:u64,pub tokens:u64,
}
impl Key {
    fn new(provider:&str,model:&str,tier:Option<&str>)->Option<Self> {
        if provider.is_empty()||model.is_empty()||provider.len()>128||model.len()>1024
            ||provider.chars().chain(model.chars()).any(char::is_control){return None;}
        let tier=tier.filter(|tier|!matches!(*tier,""|"default"|"auto"));
        if tier.is_some_and(|tier|tier.len()>64||tier.chars().any(char::is_control)){return None;}
        Some(Self{provider:provider.into(),model:model.into(),tier:tier.map(str::to_owned)})
    }
}
impl Sample {
    fn valid(&self)->bool {
        self.count.is_finite()&&self.count>0.0&&self.count<=256.0&&self.count<=self.observations as f64
            &&self.output_tokens.is_finite()&&self.output_tokens>0.0&&self.output_tokens<=1e18
            &&self.duration_ms.is_finite()&&self.duration_ms>0.0&&self.duration_ms<=1e18
            &&self.ttft_count.is_finite()&&self.ttft_count>=0.0&&self.ttft_count<=self.count
            &&self.ttft_ms.is_finite()&&self.ttft_ms>=0.0&&self.ttft_ms<=self.duration_ms
            &&(self.ttft_count>0.0||self.ttft_ms==0.0)
    }
    fn add(&mut self,ttft_ms:Option<u64>,elapsed_ms:u64,tokens:u64) {
        if self.count>=256.0 {
            self.count*=0.5;self.output_tokens*=0.5;self.duration_ms*=0.5;
            self.ttft_count*=0.5;self.ttft_ms*=0.5;
        }
        self.count+=1.0;self.output_tokens+=tokens as f64;self.duration_ms+=elapsed_ms as f64;
        self.observations=self.observations.saturating_add(1);
        if let Some(ttft)=ttft_ms.filter(|ttft|*ttft<elapsed_ms){self.ttft_count+=1.0;self.ttft_ms+=ttft as f64;}
    }
    fn value(&self)->Value {
        json!({"source":"measured","ttftMs":(self.ttft_count>0.0).then(||self.ttft_ms/self.ttft_count),
            "outputTokensPerSecond":self.output_tokens*1000.0/self.duration_ms,
            "samples":self.count,"observations":self.observations})
    }
}
const MAX_BYTES:u64=512*1024;
#[derive(Default)]
pub struct Store(BTreeMap<Key,Sample>);
#[derive(serde::Serialize,serde::Deserialize)]
struct Stored {version:u32,entries:Vec<(Key,Sample)>}
impl Store {
    pub fn read(&self,provider:&str,model:&str,tier:Option<&str>)->Option<Value> {
        Some(self.0.get(&Key::new(provider,model,tier)?)?.value())
    }
    pub fn lanes(&self,provider:&str,model:&str)->Vec<Value> {lane_values(&self.0,provider,model)}
}

fn lane_values(samples:&BTreeMap<Key,Sample>,provider:&str,model:&str)->Vec<Value> {
    samples.iter().filter(|(key,_)|key.provider==provider&&key.model==model).map(|(key,sample)| {
        let mut value=sample.value();value["tier"]=json!(key.tier);value
    }).collect()
}

pub fn load(agent_dir:&Path)->Result<Store,String> {
    let _publication = PUBLICATION.lock().unwrap_or_else(|e| e.into_inner());
    let mut store = load_file(agent_dir)?;
    if let Some(samples) = PENDING.lock().unwrap_or_else(|e| e.into_inner()).get(agent_dir) {
        for sample in samples {
            sample.apply(&mut store);
        }
    }
    Ok(store)
}

fn load_file(agent_dir:&Path)->Result<Store,String> {
    if !agent_dir.is_absolute(){return Err("model speed directory must be absolute".into());}
    let path=agent_dir.join("model-speed.json");
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind()==std::io::ErrorKind::NotFound=>return Ok(Store::default()),
        Err(error)=>return Err(error.to_string()),
        Ok(meta) if meta.len()>MAX_BYTES=>return Err("model speed history is not a bounded regular file".into()),
        Ok(_)=>{},
    }
    let mut options=std::fs::OpenOptions::new();options.read(true);
    #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.custom_flags(libc::O_NONBLOCK);}
    let mut file=options.open(&path).map_err(|error|error.to_string())?;
    let mut bytes=Vec::new();Read::by_ref(&mut file).take(MAX_BYTES+1).read_to_end(&mut bytes).map_err(|error|error.to_string())?;
    if bytes.len() as u64>MAX_BYTES{return Err("model speed history exceeds its byte bound".into());}
    let stored:Stored=serde_json::from_slice(&bytes).map_err(|error|error.to_string())?;
    let mut samples=BTreeMap::new();
    for (key,sample) in stored.entries {
        if Key::new(&key.provider,&key.model,key.tier.as_deref()).as_ref()!=Some(&key)||!sample.valid(){continue;}
        samples.entry(key).or_insert(sample);
    }
    Ok(Store(samples))
}

struct Observation {
    key: Key,
    ttft_ms: Option<u64>,
    elapsed_ms: u64,
    tokens: u64,
}
impl Observation {
    fn apply(&self, store: &mut Store) {
        store.0.entry(self.key.clone()).or_default().add(self.ttft_ms, self.elapsed_ms, self.tokens);
    }
}
static PENDING: Mutex<BTreeMap<PathBuf, VecDeque<Arc<Observation>>>> = Mutex::new(BTreeMap::new());
static PUBLICATION: Mutex<()> = Mutex::new(());
static WRITER: Mutex<Option<(mpsc::Sender<PathBuf>, thread::JoinHandle<()>)>> = Mutex::new(None);

pub fn record_in(agent_dir:&Path,timing:&Timing)->Result<(),String> {
    if !agent_dir.is_absolute(){return Err("model speed directory must be absolute".into());}
    if timing.elapsed_ms==0||timing.tokens==0{return Ok(());}
    if timing.elapsed_ms>1_000_000_000_000||timing.tokens>1_000_000_000_000{return Err("timing exceeds measurement bounds".into());}
    let key=Key::new(&timing.provider,&timing.model,timing.tier.as_deref()).ok_or("invalid timing identity")?;
    let mut worker = WRITER.lock().unwrap_or_else(|e| e.into_inner());
    if worker.is_none() {
        let (send, receive) = mpsc::channel();
        let thread = thread::Builder::new().name("ox-model-speed".into())
            .spawn(move || write_observations(receive)).map_err(|error| error.to_string())?;
        *worker = Some((send, thread));
    }
    let mut pending = PENDING.lock().unwrap_or_else(|e| e.into_inner());
    let samples = pending.entry(agent_dir.to_owned()).or_default();
    samples.push_back(Arc::new(Observation {
        key, ttft_ms: timing.ttft_ms, elapsed_ms: timing.elapsed_ms, tokens: timing.tokens,
    }));
    if samples.len() == 1 {
        worker.as_ref().unwrap().0.send(agent_dir.to_owned()).map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub fn finish_writes() {
    let worker = WRITER.lock().unwrap_or_else(|e| e.into_inner()).take();
    if let Some((send, thread)) = worker {
        drop(send);
        let _ = thread.join();
    }
}

fn write_observations(receive: mpsc::Receiver<PathBuf>) {
    for directory in receive {
        loop {
            let batch: Vec<_> = {
                let pending = PENDING.lock().unwrap_or_else(|e| e.into_inner());
                pending[&directory].iter().cloned().collect()
            };
            let staged = stage_observations(&directory, &batch);
            let _publication = PUBLICATION.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(error) = staged.and_then(|(_lock, path)| {
                std::fs::rename(&path, directory.join("model-speed.json")).map_err(|error| {
                    let _ = std::fs::remove_file(path);
                    error.to_string()
                })
            }) {
                eprintln!("Measured speed was not saved: {error}");
            }
            let mut pending = PENDING.lock().unwrap_or_else(|e| e.into_inner());
            let samples = pending.get_mut(&directory).unwrap();
            samples.drain(..batch.len());
            if samples.is_empty() {
                pending.remove(&directory);
                break;
            }
        }
    }
}

fn stage_observations(agent_dir: &Path, samples: &[Arc<Observation>]) -> Result<(std::fs::File, PathBuf), String> {
    std::fs::create_dir_all(agent_dir).map_err(|error|error.to_string())?;
    let lock_path=agent_dir.join(".model-speed.lock");
    let mut options=std::fs::OpenOptions::new();options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600).custom_flags(libc::O_NONBLOCK);}
    let lock=options.open(&lock_path).map_err(|error|error.to_string())?;
    lock.lock().map_err(|error|error.to_string())?;
    let mut store=load_file(agent_dir)?;
    for sample in samples {
        sample.apply(&mut store);
    }
    let bytes=serde_json::to_vec(&Stored{version:1,entries:store.0.into_iter().collect()}).map_err(|error|error.to_string())?;
    if bytes.len() as u64>MAX_BYTES{return Err("model speed history exceeds its byte bound".into());}
    let temporary=agent_dir.join(format!(".model-speed-{}.tmp",uuid::Uuid::new_v4()));
    let mut created=false;
    let result=(|| {
        let mut options=std::fs::OpenOptions::new();options.write(true).create_new(true);
        #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
        let mut file=options.open(&temporary).map_err(|error|error.to_string())?;
        created=true;
        file.write_all(&bytes).and_then(|_|file.sync_all()).map_err(|error|error.to_string())?;
        Ok(())
    })();
    if result.is_err()&&created {let _=std::fs::remove_file(&temporary);}
    result.map(|()| (lock, temporary))
}
static SAMPLES:LazyLock<Mutex<BTreeMap<Key,Sample>>>=LazyLock::new(||Mutex::new(BTreeMap::new()));
pub fn record(provider:&str,model:&str,ttft_ms:u64,elapsed_ms:u64,tokens:u64) {
    record_tier(provider,model,None,Some(ttft_ms),elapsed_ms,tokens);
}
pub fn record_tier(provider:&str,model:&str,tier:Option<&str>,ttft_ms:Option<u64>,elapsed_ms:u64,tokens:u64) {
    if elapsed_ms==0||tokens==0||elapsed_ms>1_000_000_000_000||tokens>1_000_000_000_000{return;}
    let Some(key)=Key::new(provider,model,tier) else{return;};
    let Ok(mut samples)=SAMPLES.lock() else {return;};
    samples.entry(key).or_default().add(ttft_ms,elapsed_ms,tokens);
}
pub fn read(provider:&str,model:&str)->Option<Value> {
    read_tier(provider,model,None)
}
pub fn read_tier(provider:&str,model:&str,tier:Option<&str>)->Option<Value> {
    let key=Key::new(provider,model,tier)?;
    let samples=SAMPLES.lock().ok()?;
    Some(samples.get(&key)?.value())
}
pub fn lanes(provider:&str,model:&str)->Vec<Value> {
    SAMPLES.lock().map(|samples|lane_values(&samples,provider,model)).unwrap_or_default()
}

