// 同样引入我们生成的 proto 代码
pub mod pb {
    tonic::include_proto!("minidb");
}

use pb::mini_db_service_client::MiniDbServiceClient;
use pb::{DeleteRequest, GetRequest, SetRequest, RequestVoteArgs};
use std::io::{self, Write};// 引入输入输出库

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 建立与服务器的 gRPC 网络连接 (注意这里需要加上 http:// 前缀)
    let mut client = match MiniDbServiceClient::connect("http://127.0.0.1:9527").await {
        Ok(c) => c,
        Err(e) => {
            println!("❌ 连接服务器失败，请确认服务端是否已启动！错误: {}",  e);
            return Ok(());
        }
    };
    println!("=====================================");
    println!("🚀 欢迎来到 MiniDB 交互式终端 CLI");
    println!("📡 已成功连接到 127.0.0.1:9527");
    println!("💡 提示: 支持的命令有 SET, GET, DEL, EXIT");
    println!("=====================================\n");

    // 2. 开启无限循环 (REPL 核心)
    loop {
        // 打印提示符并刷新输出缓冲区，让它显示在同一行
        print!("minidb> ");
        io::stdout().flush()?;

        // 读取用户键盘输入
        let mut input = String::new();
        io::stdin().read_line(&mut input)?;
        let input = input.trim();

        if input.is_empty() {
            continue;
        }
        // 解析命令。我们用 splitn(3) 把输入最多切成 3 份：命令、Key、Value。
        // 这样可以允许 Value 内部包含空格 (比如: set author my name is lei)
        let parts: Vec<&str> = input.splitn(3, ' ').collect();
        let cmd = parts[0].to_lowercase();// 把命令转成小写，方便匹配

        // 3. 根据不同的命令，向服务器发送不同的 gRPC 请求
        match cmd.as_str() {
            "set" => {
                if parts.len() < 3 {
                    println!("❌ 语法错误。用法: set <key> <value>");
                    continue;
                }
                let req = tonic::Request::new(SetRequest {
                    key: parts[1].as_bytes().to_vec(),
                    value: parts[2].as_bytes().to_vec(),
                });
                match client.set(req).await {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("❌ 写入失败: {}", e.message()),
                }
            }
            "get" => {
                if parts.len() < 2 {
                    println!("❌ 语法错误。用法: get <key>");
                    continue;
                }
                let req = tonic::Request::new(GetRequest {
                    key: parts[1].as_bytes().to_vec(),
                });
                match client.get(req).await {
                    Ok(resp) => {
                        let data = resp.into_inner();
                        if data.found {
                            println!("\"{}\"", String::from_utf8_lossy(&data.value));
                        } else {
                            println!("(nil)");
                        }
                    }
                    Err(e) => println!("❌ 读取失败: {}", e.message()),
                }
            }
            "del" => {
                if parts.len() < 2 {
                    println!("❌ 语法错误。用法: del <key>");
                    continue;
                }
                let req = tonic::Request::new(DeleteRequest {
                    key: parts[1].as_bytes().to_vec(),
                });
                match client.delete(req).await {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("❌ 删除失败: {}", e.message()),
                }
            }
            "vote" => {
                // 模拟节点 1 (候选人) 向服务端发送拉票请求
                let req = tonic::Request::new(RequestVoteArgs {
                    term: 1,
                    candidate_id: 1, // 我是节点 1，快投给我！
                    last_log_index: 0,
                    last_log_term: 0,
                });
                match client.request_vote(req).await {
                    Ok(resp) => {
                        let data = resp.into_inner();
                        if data.vote_granted {
                            println!("🎉 太棒了！对方同意把票投给我了！(对方任期: {})", data.term);
                        } else {
                            println!("😭 对方残忍地拒绝了我的拉票请求...");
                        }
                    }
                    Err(e) => println!("❌ 拉票网络请求失败: {}", e.message()),
                }
            }
            "exit" | "quit" => {
                println!("👋 再见，架构师！");
                break;
            }
            _ => {
                println!("❌ 未知命令: '{}'。支持: set, get, del, exit", cmd);
            }
        }
    }
    Ok(())
}
