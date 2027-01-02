pub mod tcp;

use std::io::{self, Write};

use anyhow::Result;
use common::proto::Event;

pub fn emit(event: Event) -> Result<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &event)?;
    writeln!(output)?;
    Ok(output.flush()?)
}
