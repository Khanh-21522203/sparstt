use sparstt_client::context::SparkContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ctx = SparkContext::connect("http://127.0.0.1:50051").await?;

    let rdd = ctx
        .text_file("data/input.txt")
        .map("to_int")
        .filter("is_positive");

    let count = rdd.count().await?;

    println!("Positive numbers: {}", count);

    Ok(())
}