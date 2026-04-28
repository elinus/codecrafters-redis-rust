use std::{
    io::{Result, Write},
    net::TcpStream,
};

pub fn write_null(writer: &mut TcpStream) -> Result<()> {
    writer.write_all(b"$-1\r\n")
}

pub fn write_empty_array(writer: &mut TcpStream) -> Result<()> {
    writer.write_all(b"*0\r\n")
}

pub fn write_bulk(writer: &mut TcpStream, value: &str) -> Result<()> {
    write!(writer, "${}\r\n{}\r\n", value.len(), value)
}

pub fn write_array(writer: &mut TcpStream, values: &[String]) -> Result<()> {
    write!(writer, "*{}\r\n", values.len())?;

    for v in values {
        write_bulk(writer, v)?;
    }

    Ok(())
}

pub fn normalize_index(idx: i64, len: i64, is_end: bool) -> i64 {
    if idx < 0 {
        if is_end {
            (len + idx).max(-1)
        } else {
            (len + idx).max(0)
        }
    } else if is_end {
        idx.min(len - 1)
    } else {
        idx.min(len)
    }
}
