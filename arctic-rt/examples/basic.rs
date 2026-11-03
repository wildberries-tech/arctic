//! Spawn local tasks and collect their results.

use std::rc::Rc;

use arctic_rt::{Result, Runtime, spawn, yield_now};

fn main() -> Result<()> {
    Runtime::builder().build()?.block_on(async {
        let greeting = Rc::new(String::from("hello from Arctic"));
        let mut tasks = Vec::new();

        for id in 1..=3 {
            let greeting = Rc::clone(&greeting);
            tasks.push(spawn(async move {
                yield_now().await;
                format!("task {id}: {greeting}")
            })?);
        }

        for task in tasks {
            println!("{}", task.await?);
        }
        Ok(())
    })?
}
