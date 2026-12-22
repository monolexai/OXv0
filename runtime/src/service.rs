use std::io::{self, BufRead, Write};
use ox_status::service::{Request, MAX_FRAME_BYTES};

pub fn run(args: Vec<String>) -> ox_runtime::Result<()> {
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["jev", "--stdio"] => serve(),
        ["jev", "import", path] => {
            let imported = ox_auth::import_api_key_file("typesafe", std::path::Path::new(path))?;
            println!("{}", serde_json::json!({"provider":"typesafe", "imported":imported,
                "verified":true, "sourceRetained":true, "authContext":ox_auth::auth_store_context()?}));
            Ok(())
        }
        _ => Err("service jev --stdio | service jev import <private-key-file>".into()),
    }
}

fn serve() -> ox_runtime::Result<()> {
    use std::io::Read;
    let input = io::stdin();
    let mut input = input.lock();
    let output = io::stdout();
    let mut output = output.lock();
    loop {
        let mut line = Vec::new();
        let count = input.by_ref().take((MAX_FRAME_BYTES + 1) as u64).read_until(b'\n', &mut line)?;
        if count == 0 { return Ok(()); }
        if count > MAX_FRAME_BYTES || line.last() != Some(&b'\n') { return Err("Jev request exceeds frame limit".into()); }
        let request: Request = serde_json::from_slice(&line).map_err(|_| "Invalid Jev request")?;
        let response = ox_status::native::respond(request);
        serde_json::to_writer(&mut output, &response)?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
}
