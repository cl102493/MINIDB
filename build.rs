fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 告诉 tonic-build 编译我们的 proto 文件
    tonic_build::compile_protos("proto/minidb.proto")?;
    Ok(())
}

