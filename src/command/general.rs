use std::{io::Write, net::TcpStream};

pub fn handle_ping(writer: &mut TcpStream) -> std::io::Result<()> {
    writer.write_all(b"+PONG\r\n")?;
    Ok(())
}

pub fn handle_echo(
    args: &[String],
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    for arg in &args[1..] {
        write!(writer, "${}\r\n{}\r\n", arg.len(), arg)?;
    }
    Ok(())
}
