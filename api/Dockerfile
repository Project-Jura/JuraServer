FROM rust:1.83

RUN apt-get update && apt-get install -y cmake g++ && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app
COPY Cargo.toml ./
COPY src ./src

RUN cargo build --release

EXPOSE 8080

CMD ["/usr/src/app/target/release/api"]
