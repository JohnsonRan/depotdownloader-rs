use std::path::PathBuf;

const PROTOS: &[&str] = &[
    "steammessages_base.proto",
    "steammessages_clientserver.proto",
    "steammessages_clientserver_2.proto",
    "steammessages_clientserver_login.proto",
    "steammessages_clientserver_appinfo.proto",
    "steammessages_auth.steamclient.proto",
    "steammessages_contentsystem.steamclient.proto",
    "steammessages_publishedfile.steamclient.proto",
    "steammessages_cloud.steamclient.proto",
    "content_manifest.proto",
];

fn main() {
    let proto_dir = PathBuf::from("proto");
    println!("cargo:rerun-if-changed=proto");

    let files: Vec<PathBuf> = PROTOS.iter().map(|p| proto_dir.join(p)).collect();
    let fds =
        protox::compile(&files, [&proto_dir]).expect("failed to parse Steam protobuf definitions");

    let mut config = prost_build::Config::new();
    // Bytes fields are large (manifest payloads, PICS buffers, chunk ids); keep them cheap to clone.
    config.bytes(["."]);
    config
        .compile_fds(fds)
        .expect("failed to generate Rust code for Steam protobuf definitions");
}
