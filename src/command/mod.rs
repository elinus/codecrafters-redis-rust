use crate::store::{kv::Store, list::SharedListStore};

use std::{
    io::{Result, Write},
    net::TcpStream,
};

mod general;
mod list;
mod string;

pub fn handle_command(
    args: &[String],
    store: &Store,
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> Result<()> {
    let command = match args.first() {
        Some(cmd) => cmd.to_lowercase(),
        None => return Ok(()),
    };

    match command.as_str() {
        "ping" => general::handle_ping(writer)?,
        "echo" => general::handle_echo(args, writer)?,
        "set" => string::handle_set(args, store, writer)?,
        "get" => string::handle_get(args, store, writer)?,
        "rpush" => list::handle_rpush(args, list_store, writer)?,
        "lpush" => list::handle_lpush(args, list_store, writer)?,
        "lrange" => list::handle_lrange(args, list_store, writer)?,
        "llen" => list::handle_llen(args, list_store, writer)?,
        "lpop" => list::handle_lpop(args, list_store, writer)?,
        "blpop" => list::handle_blpop(args, list_store, writer)?,
        _ => writer.write_all(b"-ERR unknown command\r\n")?,
    }

    Ok(())
}
