//! The component of the tests of `wasm` tasks, built by them with `rustc` for
//! `wasm32-wasip2`. It does what its arguments say.

use std::io::{Read, Write};

fn main() {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["echo"] => {
            eprintln!("first line");
            eprint!("no end");
            println!("{input}");
        }
        ["env"] => println!("{}", std::env::vars().count()),
        // Whether each file can be read, changed and removed.
        ["files", ..] => {
            let done = args[1..].iter().map(|file| {
                let read = std::fs::read(file).is_ok();
                let write = std::fs::write(file, "changed").is_ok();
                format!("[{read},{write}]")
            });
            println!("[{}]", done.collect::<Vec<_>>().join(","));
        }
        ["connect", to] => {
            let connected = std::net::TcpStream::connect(to).is_ok();
            println!("{connected}");
        }
        ["memory", mib] => {
            let bytes = vec![1u8; mib.parse::<usize>().unwrap() << 20];
            println!("{}", bytes.len() >> 20);
        }
        ["loop"] => {
            eprintln!("computing");
            loop {
                std::hint::black_box(0);
            }
        }
        ["exit"] => {
            eprintln!("giving up");
            std::process::exit(3);
        }
        ["text"] => std::io::stdout().write_all(b"not json").unwrap(),
        _ => panic!("unknown mode {args:?}"),
    }
}
