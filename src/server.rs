use std::{
    io::{BufRead, BufReader},
    net::TcpStream,
};

use crate::{
    command,
    store::{kv::Store, list::SharedListStore},
};

pub fn handle_connection(
    stream: TcpStream,
    store: Store,
    list_store: SharedListStore,
) {
    let mut reader = BufReader::new(&stream);
    let mut writer = stream.try_clone().expect("Could not clone stream");

    let mut args: Vec<String> = Vec::new();
    let mut expected_argc = 0usize;

    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break, // client disconnected
            Ok(_) => {}
            Err(e) => {
                eprintln!("Read error: {e}");
                break;
            }
        }

        let line = line.trim_end();

        if let Some(rest) = line.strip_prefix('*') {
            // Array header: *<count>
            expected_argc = rest.parse().unwrap_or(0);
            args.clear();
        } else if line.starts_with('$') {
            // Bulk-string length prefix — the value follows on the next line,
            // so we just skip this line and read the value below.
        } else {
            args.push(line.to_string());
            if args.len() == expected_argc {
                if let Err(e) = command::handle_command(
                    &args,
                    &store,
                    &list_store,
                    &mut writer,
                ) {
                    eprintln!("Command error: {e}");
                }
                args.clear();
                expected_argc = 0;
            }
        }
    }
}
