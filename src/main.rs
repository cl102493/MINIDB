use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use rand::Rng; // 引入随机数生成器
use tokio::time::{sleep, Duration}; // 引入异步睡眠函数
use std::time::Instant; // 👈 新增：用来计算时间

use tonic::{transport::Server, Request, Response, Status};

pub mod raft; // 告诉 Rust 编译器我们要使用刚才新建的 raft.rs 模块
use raft::{RaftNode, Role, LogEntry}; // 引入相关的结构体和枚举

use pb::mini_db_service_client::MiniDbServiceClient; // 让服务端也能当客户端发请求

pub mod pb {
    // 这里的 "minidb" 对应我们在 proto 文件里写的 package minidb;
    tonic::include_proto!("minidb"); 
}

// 引入生成的 服务端 Trait 和 数据结构
use pb::mini_db_service_server::{MiniDbService, MiniDbServiceServer};
use pb::{GetRequest, GetResponse, SetRequest, SetResponse, DeleteRequest, DeleteResponse, RequestVoteArgs, RequestVoteReply, AppendEntriesArgs, AppendEntriesReply};
// ================= 1. 数据结构定义 =================

// 我们需要知道这条数据是正常的键值对，还是一个“删除标记”
// 在追加日志模型中，删除并不是去磁盘上把旧数据抹掉，而是追加一条“删除标记”
#[derive(Debug, PartialEq)]
pub enum  RecordType {
    Normal,  
    Deleted,  
}

// 这是我们在内存中表示一条日志记录的结构体
#[derive(Debug)]
pub struct LogRecord {
    pub key: Vec<u8>,   // Key，使用字节数组，因为磁盘不认识字符串
    pub value: Vec<u8>,
    pub  rec_type: RecordType,
}

#[derive(Debug, Clone, Copy)]
pub struct  LogRecordPos {
    pub file_id: u32, // 文件编号，比如 1 代表 0001.data
    pub offset: u64,  // 数据在文件中的起始位置 (字节)
    pub size: u32,    // 这条数据在磁盘上占据的总字节数 (用于精准读取)
}

impl LogRecord {
    // 核心逻辑：将结构体打包成二进制字节数组 (Vec<u8>)
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new(); // 创建一个空的字节缓冲区

        // 1. 写入类型 (1 个字节)
        let type_byte = match self.rec_type {
            RecordType::Normal => 0u8,
            RecordType::Deleted => 1u8,
        };
        buf.push(type_byte);
        // 2. 写入 Key 的长度 (4 个字节)。
        // 我们把长度转换为 u32 类型，然后用 to_le_bytes() 转成小端序的 4 字节数组
        let key_size = self.key.len() as u32;
        buf.extend_from_slice(&key_size.to_le_bytes());

        // 3. 写入 Value 的长度 (4 个字节)
        let value_size = self.value.len() as u32;
        buf.extend_from_slice(&value_size.to_le_bytes());

        // 4. 写入 Key 的真实数据
        buf.extend_from_slice(&self.key);

        // 5. 写入 Value 的真实数据
        buf.extend_from_slice(&self.value);

        buf
    }

    // 新增：从文件中按顺序读取并还原出一条完整的记录
    // 返回 Option 是因为文件总有读完的时候，读完了就返回 None
    // pub fn read_from(file: &mut File) -> Result<Option<LogRecord>, io::Error> {
    //     let mut type_buf = [0u8; 1];
    //     match file.read_exact(&mut type_buf) {
    //         Ok(_) => {}
    //         Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
    //         Err(e) => return Err(e), 
    //     }

    //     let rec_type = if type_buf[0] == 0 {
    //         RecordType::Normal
    //     } else {
    //         RecordType::Deleted
    //     };

    //     let mut key_len_buf = [0u8; 4];
    //     file.read_exact(&mut key_len_buf)?;
    //     let key_len = u32::from_le_bytes(key_len_buf) as usize;

    //     let mut val_len_buf = [0u8; 4];
    //     file.read_exact(&mut val_len_buf)?;
    //     let val_len = u32::from_le_bytes(val_len_buf) as usize;

    //     let mut key = vec![0u8; key_len];
    //     file.read_exact(&mut key)?;

    //     let mut value = vec![0u8; val_len];
    //     file.read_exact(&mut value)?;

    //     Ok(Some(LogRecord {
    //         key,
    //         value,
    //         rec_type,
    //     }))
    // }
}

// ================= 2. 数据库引擎核心 =================
pub struct MiniDB {
    pub index: HashMap<Vec<u8>, LogRecordPos>,  // 内存索引
    pub active_file: File,
    pub active_file_id: u32,
    pub active_file_offset: u64,
}

impl MiniDB {
    // 初始化数据库
    pub  fn new() -> Self {
        let mut  index = HashMap::new();
        let mut active_file_id = 1;
        let mut active_file_offset = 0;

        // 1. 获取所有排序好的文件 ID
        let file_ids = Self::get_file_ids();

        // 2. 遍历文件，加载索引
        for file_id in file_ids {
            let file_name = format!("{:04}.data", file_id);
            println!("🔄 正在扫盘恢复文件: {}", file_name);
            
            // 调用我们拆分出去的单文件解析逻辑
            active_file_offset = Self::load_index_from_file(file_id, &mut index);
            active_file_id = file_id;
        }

        println!("✅ 重建完毕！共恢复了 {} 条索引。当前活跃文件是 {:04}.data，偏移量: {}", 
                 index.len(), active_file_id, active_file_offset);
        
        let active_file_name = format!("{:04}.data", active_file_id);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&active_file_name)
            .expect("无法打开活跃文件");

        MiniDB { 
            index, 
            active_file: file,
            active_file_id: 1,
            active_file_offset,   
        }
    }

    // 写入数据：落盘 + 更新内存索引
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        let record = LogRecord {
            key: key.clone(),
            value,
            rec_type:RecordType::Normal,
        };
        
        // 2. 编码成二进制
        let encded = record.encode();
        let size = encded.len() as u32;

        const MAX_FILE_SIZE: u64 = 100;

        if self.active_file_offset + (size as u64) > MAX_FILE_SIZE {
            // 1. 编号加 1
            self.active_file_id += 1;
            let new_file_name = format!("{:04}.data", self.active_file_id);

            // 2. 创建并打开新文件，直接替换掉旧的 active_file
            // (Rust 会自动帮我们安全地关闭旧文件)
            self.active_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&new_file_name)
                .expect("无法创建新的活跃文件");

            self.active_file_offset = 0;
            println!("📁 触发文件切分！当前活跃文件切换至: {}", new_file_name);
        }

        // 3. 追加写入磁盘
        self.active_file.write_all(&encded).expect("写入文件失败");

        // 4. 构建内存指针（核心！）
        let pos = LogRecordPos {
            file_id: self.active_file_id,
            offset: self.active_file_offset,
            size,
        };
        // 5. 更新 HashMap 内存索引
        self.index.insert(key, pos);

        // 6. 移动文件的游标 offset，为下一次写入做准备
        self.active_file_offset += size as u64;    
    }

    pub fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        // 1. 查内存导航仪 (O(1) 速度)
        // 如果 HashMap 里没有这个 key，说明数据不存在，直接返回 None
        let pos = match self.index.get(key) {
            Some(p) => p,
            None => return None,
        };

        // 2. 找到对应的文件并打开 (只读模式)
        // 利用 format! 宏，把 file_id (比如 1) 变成 "0001.data"
        let file_name = format!("{:04}.data", pos.file_id);
        let mut file = File::open(file_name).expect("无法打开");

        file.seek(SeekFrom::Start(pos.offset)).expect("游标定位失败");

        // 4. 把这条记录完整地读进内存
        let mut record_bytes = vec![0u8; pos.size as usize];
        file.read_exact(&mut record_bytes).expect("读取记录数据失败");

        // 5. 极速拆包提取 Value (黑科技)
        // 我们知道格式是：[1字节类型] + [4字节Key长] + [4字节Val长] + [Key内容] + [Value内容]
        // 头部固定是 1 + 4 + 4 = 9 个字节。
        // 所以 Value 的起始位置刚好是：9 + Key的长度
        let header_size = 9;
        let value_start = header_size + key.len();
        // 利用 Rust 的切片(Slice)语法，直接把 Value 那一段切出来！
        let value_bytes = record_bytes[value_start..].to_vec();

        Some(value_bytes) // 返回成功找到的 Value
    }

    pub fn delete(&mut self, key: &[u8]) {
        // 1. 如果内存index里根本没有这个 key，说明本来就不存在，直接返回即可
        if !self.index.contains_key(key) {
            return;
        }

        // 2. 构造一条特殊的 Tombstone (墓碑) 记录
        let record = LogRecord {
            key: key.to_vec(),
            value: vec![],
            rec_type: RecordType::Deleted,
        };
        // 3. 编码成二进制
        let encoded = record.encode();
        let size = encoded.len() as u32;
        // 4. 追加写入磁盘文件
        self.active_file.write(&encoded).expect("写入删除失败1");

        // 5. 最重要的一步：从内存的 HashMap 中把这个 Key 删掉！
        self.index.remove(key);

        // 6. 移动文件的游标 offset，为下一次写入做准备
        self.active_file_offset += size as u64;
    }

    // ==========================================
    // 垃圾回收 (Compaction)：终极空间清理术
    // ==========================================
    pub fn compact(&mut self) {
        println!("🧹 开始执行 Compaction 垃圾回收...");

        // 1. 创建一个全新的文件，ID 为当前活跃文件 ID + 1
        let compact_file_id = self.active_file_id + 1;
        let compact_file_name = format!("{:04}.data", compact_file_id);
        
        let mut compact_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&compact_file_name)
            .expect("无法创建 Compaction 新文件");

        let mut compact_offset = 0;
        let mut new_index = HashMap::new();

        // 🌟 应对 Rust 借用检查器的黑科技：
        // 因为后面我们要调用 self.get()，它需要借用 &self。
        // 但我们同时又要修改 HashMap，所以不能直接遍历 self.index。
        // 解决办法：先把所有有效的 Key 收集到一个独立的数组里。
        let valid_keys: Vec<Vec<u8>> = self.index.keys().cloned().collect();

        // 2. 遍历所有有效的 Key，把最新数据提纯到新文件中
        for key in valid_keys {
            // 利用我们之前写好的 get 方法，直接把最新有效的 Value 读出来
            if let Some(value) = self.get(&key) {
                // 构造成正常的写入记录
                let record = LogRecord {
                    key: key.clone(),
                    value,
                    rec_type: RecordType::Normal,
                };
                
                let encoded = record.encode();
                let size = encoded.len() as u32;

                // 写入全新的紧凑文件
                compact_file.write_all(&encoded).expect("写入 Compaction 文件失败");

                // 记录下它在新文件中的坐标
                new_index.insert(key, LogRecordPos {
                    file_id: compact_file_id,
                    offset: compact_offset,
                    size,
                });

                compact_offset += size as u64;
            }
        }

        // 3. 偷天换日：用新的状态替换掉 MiniDB 里的旧状态
        self.index = new_index;
        self.active_file = compact_file;
        let old_active_id = self.active_file_id; // 记住旧的 ID，等下用来删文件
        self.active_file_id = compact_file_id;
        self.active_file_offset = compact_offset;

        // 4. 暴力清理：把旧的碎片文件统统删掉！
        let all_file_ids = Self::get_file_ids();
        for id in all_file_ids {
            if id <= old_active_id {
                let old_file_name = format!("{:04}.data", id);
                // std::fs::remove_file 会把文件从硬盘上物理删除
                if let Err(e) = std::fs::remove_file(&old_file_name) {
                    println!("⚠️ 清理旧文件 {} 失败: {}", old_file_name, e);
                } else {
                    println!("🔥 已物理删除旧碎片文件: {}", old_file_name);
                }
            }
        }

        println!("✅ Compaction 完成！数据已全部提纯至 {}，当前有效数据量: {} 条", 
                 compact_file_name, self.index.len());

    }


    // ==========================================
    // 辅助方法 1：扫描目录，获取从小到大排序的 File ID
    // ==========================================
    fn get_file_ids() -> Vec<u32> {
        let mut file_ids = Vec::new();
        if let Ok(entries) = std::fs::read_dir(".") {
            for entry in entries.flatten() {
                let file_name = entry.file_name().into_string().unwrap();
                if file_name.ends_with(".data") {
                    let id_str = file_name.trim_end_matches(".data");
                    if let Ok(id) = id_str.parse::<u32>() {
                        file_ids.push(id);
                    }
                }
            }
        }
        file_ids.sort(); // 确保顺序
        file_ids
    }

    // ==========================================
    // 辅助方法 2：解析单个文件，把坐标写入 HashMap，并返回文件的当前 Offset
    // ==========================================
    fn load_index_from_file(file_id: u32, index: &mut HashMap<Vec<u8>, LogRecordPos>) -> u64 {
        let file_name = format!("{:04}.data", file_id);
        let mut current_offset = 0;

        if let Ok(mut file) = File::open(&file_name) {
            loop {
                let mut header = [0u8; 9];
                match file.read_exact(&mut header) {
                    Ok(_) => {}
                    Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                    Err(e) => panic!("恢复数据时读取失败: {}", e),
                }

                let rec_type = header[0];
                let key_len = u32::from_le_bytes(header[1..5].try_into().unwrap()) as usize;
                let val_len = u32::from_le_bytes(header[5..9].try_into().unwrap()) as usize;
                let total_size = (9 + key_len + val_len) as u32;

                let mut key = vec![0u8; key_len];
                file.read_exact(&mut key).expect("读取 Key 失败");

                // 跳过 Value
                file.seek(SeekFrom::Current(val_len as i64)).expect("跳过 Value 失败");

                if rec_type == 0 {
                    index.insert(key.clone(), LogRecordPos {
                        file_id,
                        offset: current_offset,
                        size: total_size,
                    });
                } else {
                    index.remove(&key);
                }
                current_offset += total_size as u64;
            }
        }
        
        current_offset // 返回这个文件最终扫到了哪个位置
    }

}


// // ================= 3. 测试运行 =================
// fn main() {
//     // let mut db = MiniDB::new();
//     // println!("--- 开始高频写入数据 ---");
//     // for i in 1..10 {
//     //     let key = format!("key_{}", i);
//     //     let value = format!("这是一段比较长的测试数据，用来快速撑爆100字节的限制_编号_{}", i);
        
//     //     db.set(key.into_bytes(), value.into_bytes());
//     // }

//     // println!("--- 写入完成 ---");
//     // println!("\n--- 测试跨文件读取 ---");
//     // // 试试读取第一条数据 (它肯定在旧文件里)
//     // if let Some(val) = db.get(b"key_1") {
//     //     println!("读取 key_1 成功: {}", String::from_utf8_lossy(&val));
//     // }
//     // // 试试读取最后一条数据 (它肯定在新文件里)
//     // if let Some(val) = db.get(b"key_10") {
//     //     println!("读取 key_10 成功: {}", String::from_utf8_lossy(&val));
//     // } 


//     // println!("=== 模拟数据库服务断电后重启 ===");
//     // // 这里会触发我们刚才写的 read_dir 和 sort 逻辑，去读取你之前留下的 0001, 0002, 0003.data...
//     // let mut db = MiniDB::new(); 

//     // println!("\n=== 跨文件查询测试 ===");
//     // // 试试跨越多个文件读取之前的数据 (不用重新 db.set)
//     // if let Some(val) = db.get(b"key_2") {
//     //     println!("读取 key_2 成功: {}", String::from_utf8_lossy(&val));
//     // } else {
//     //     println!("读取 key_2 失败：找不到数据！");
//     // }

//     // if let Some(val) = db.get(b"key_9") {
//     //     println!("读取 key_9 成功: {}", String::from_utf8_lossy(&val));
//     // } else {
//     //     println!("读取 key_9 失败：找不到数据！");
//     // }  


//     // ⚠️ 测试前建议：把项目目录下的 .data 文件全部手动删掉，从零开始看效果最震撼！
//     println!("=== 1. 启动数据库并制造垃圾 ===");
//     let mut db = MiniDB::new();

//     // 疯狂写入 10 次同一个 Key，这会产生 9 条失效的历史版本垃圾！
//     for i in 1..=10 {
//         let val = format!("这是 user_1 的第 {} 次更新记录", i);
//         db.set(b"user_1".to_vec(), val.into_bytes());
//     }

//     // 写入一些其他数据
//     db.set(b"user_2".to_vec(), b"user_2".to_vec());
//     db.set(b"user_3".to_vec(), b"delete_user".to_vec());

//     // 删除 user_3 (产生一条墓碑垃圾)
//     db.delete(b"user_3");

//     println!("目前 HashMap 里的有效数据只有 {} 条，但硬盘上肯定产生了一堆碎片文件。", db.index.len());

//     println!("\n=== 2. 召唤神龙：执行 Compaction ===");
//     // 见证奇迹的时刻
//     db.compact();

//     println!("\n=== 3. 验证数据是否依然存活 ===");
//     if let Some(val) = db.get(b"user_1") {
//         println!("查询 user_1 成功: {}", String::from_utf8_lossy(&val));
//     }
//     if let Some(val) = db.get(b"user_2") {
//         println!("查询 user_2 成功: {}", String::from_utf8_lossy(&val));
//     }
//     if db.get(b"user_3").is_none() {
//         println!("查询 user_3 成功: 数据不存在 (符合预期)");
//     }
// }

// ==========================================
// 👑 Raft 核心机制：随机选举定时器
// ==========================================
async fn run_election_timer(raft_state: Arc<Mutex<RaftNode>>, _my_port: u16) {
    let cluster_addrs = vec![
        (1, "http://127.0.0.1:9527"),
        (2, "http://127.0.0.1:9528"),
        (3, "http://127.0.0.1:9529"),
    ];

    loop {
        let timeout = rand::thread_rng().gen_range(150..=300);
        tokio::time::sleep(tokio::time::Duration::from_millis(timeout)).await;
        
        let (my_id, current_term) = {
            let mut node = raft_state.lock().unwrap();
            if node.role == Role::Leader {
                continue; // 已经是老大了，安睡吧
            }
            // 🌟 核心新增：检查距离上次听到心跳，是不是真的超过了超时时间？
            if node.last_heartbeat.elapsed().as_millis() < timeout as u128 {
                continue; // 皇恩浩荡，刚刚才发过心跳，我不饿，继续当顺民！
            }

            // 真的饿死了，忍无可忍！
            node.become_candidate();
            node.last_heartbeat = Instant::now(); // 重置自己的时间
            (node.id, node.current_term)
        }; 

        println!("📢 节点 {} 发起第 {} 届选举，开始向全网拉票...", my_id, current_term);

        for item in &cluster_addrs {
            let target_node_id = item.0;                 
            let addr_string = item.1.to_string();        
            let req_my_id = my_id;                       
            let req_term = current_term;                 

            if target_node_id == req_my_id { 
                continue; 
            }

            // 🌟 核心新增：克隆一份 Arc 智能指针，专门给这个后台网络请求任务使用
            let raft_state_clone = Arc::clone(&raft_state);

            tokio::spawn(async move {
                if let Ok(mut client) = pb::mini_db_service_client::MiniDbServiceClient::connect(addr_string).await {
                    let req = tonic::Request::new(pb::RequestVoteArgs {
                        term: req_term,
                        candidate_id: req_my_id,
                        last_log_index: 0,
                        last_log_term: 0,
                    });
                    
                    if let Ok(resp) = client.request_vote(req).await {
                        let data = resp.into_inner();
                        
                        if data.vote_granted {
                            // 收到赞成票了！赶紧拿锁更新状态
                            let mut node = raft_state_clone.lock().unwrap();
                            
                            // 【极其重要的 Raft 安全检查】
                            // 必须确保我依然是 Candidate，且还是发请求时的那个任期。
                            // 防止这是几秒钟前网络卡顿现在才送到的“旧选票”！
                            if node.role == Role::Candidate && node.current_term == req_term {
                                node.votes_received += 1;
                                println!("🎉 收到节点 {} 的赞成票！(当前总票数: {})", target_node_id, node.votes_received);
                                
                                // 判断多数派 (3节点的多数派是 2)
                                if node.votes_received >= 2 {
                                    node.role = Role::Leader; // 👑 身份转变！
                                    println!("======================================================");
                                    println!("👑 霸业已成！节点 {} 成功收集 {} 票，正式加冕为第 {} 届 LEADER！", node.id, node.votes_received, node.current_term);
                                    println!("======================================================\n");
                                }
                            }
                        }
                    }
                }
            });
        }
    }
}

// ==========================================
// 👑 Raft 核心机制：Leader 心跳广播 (镇压暴动)
// ==========================================
async fn run_heartbeat_timer(raft_state: Arc<Mutex<RaftNode>>) {
    let cluster_addrs = vec![
        (1, "http://127.0.0.1:9527"),
        (2, "http://127.0.0.1:9528"),
        (3, "http://127.0.0.1:9529"),
    ];

    loop {
        // 💓 心跳间隔必须比选举超时 (150ms) 短得多，通常设定为 50ms
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

      let (my_id, current_term, is_leader, my_logs, my_commit_index) = { // 👈 多拿一个 commit_index
            let node = raft_state.lock().unwrap();
            (node.id, node.current_term, node.role == Role::Leader, node.log.clone(), node.commit_index) 
        };

        if !is_leader {
            continue; // 不是 Leader 就乖乖睡觉，没资格发心跳
        }
        // 2. 把我们内部的 raft::LogEntry 翻译成网络协议的 pb::ProtoLogEntry
        let pb_entries: Vec<pb::ProtoLogEntry> = my_logs.into_iter().map(|e| pb::ProtoLogEntry {
            term: e.term,
            index: e.index,
            command_type: e.command_type,
            key: e.key,
            value: e.value,
        }).collect();

        // 只有 Leader 会走到这里！向全网展示天威！
        for item in &cluster_addrs {
            let target_node_id = item.0;                 
            let addr_string = item.1.to_string();        
            let req_my_id = my_id;                       
            let req_term = current_term;                 

            if target_node_id == req_my_id { continue; }
            let req_entries = pb_entries.clone(); // 给每个群众都复印一份

            tokio::spawn(async move {
                if let Ok(mut client) = pb::mini_db_service_client::MiniDbServiceClient::connect(addr_string).await {
                    let req = tonic::Request::new(pb::AppendEntriesArgs {
                        term: req_term,
                        leader_id: req_my_id,
                        entries: req_entries,
                        leader_commit: my_commit_index,
                    });
                    
                    // 发送心跳包！(这里我们暂时不在乎群众的回复，只要发过去就能镇压他们)
                    let _ = client.append_entries(req).await;
                }
            });
        }
    }
}
// ==========================================
// 👑 Raft 终极齿轮：状态机应用器 (真正写入物理硬盘)
// ==========================================
async fn run_state_machine_applier(raft_state: Arc<Mutex<RaftNode>>, db_state: Arc<Mutex<MiniDB>>) {
    loop {
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await; // 每 10 毫秒检查一次

        // 1. 锁住 Raft 状态机，看看有没有还没执行的圣旨
        let (commit_index, last_applied) = {
            let node = raft_state.lock().unwrap();
            (node.commit_index, node.last_applied)
        };

        // 2. 如果有！开始干活！
        if commit_index > last_applied {
            // 把需要执行的日志找出来 (因为 index 是从 1 开始的，所以数组下标要 -1)
            let log_to_apply = {
                let node = raft_state.lock().unwrap();
                node.log[(last_applied) as usize].clone()
            };

            // 3. 拿到我们第 1 个月写的单机引擎的锁！真正写盘！
            let mut db = db_state.lock().unwrap();
            if log_to_apply.command_type == "SET" {
                db.set(log_to_apply.key.clone(), log_to_apply.value.clone());
                println!("💿 [状态机] 物理写盘成功！(Index: {}, 执行 SET 命令)", log_to_apply.index);
            }

            // 4. 更新我已经执行过的进度
            let mut node = raft_state.lock().unwrap();
            node.last_applied += 1;
        }
    }
}

// ==========================================
// gRPC 网络服务层
// ==========================================
// 定义一个包裹了我们单机引擎的服务结构体
pub struct MyMiniDbService {
    // 穿上 Arc 和 Mutex 铠甲的单机引擎！
    db: Arc<Mutex<MiniDB>>,
    raft: Arc<Mutex<RaftNode>>,
}


// 使用 tonic 的宏，实现我们在 proto 中定义的三个 RPC 方法
#[tonic::async_trait]
impl MiniDbService for MyMiniDbService {
   // ==========================================
    // 👑 客户端写请求入口 (两阶段提交的第 1 阶段)
    // ==========================================
    async fn set(&self, request: Request<SetRequest>) -> Result<Response<SetResponse>, Status> {
        let req = request.into_inner();  // 解包拿到真实数据
        // 1. 获取Raft状态锁
        let mut node = self.raft.lock().unwrap();

        //2. 身份核验：只有 Leader 才有资格接客！
        if node.role != Role::Leader {
            println!("🚫 拒绝写请求：我只是个群众 (节点 {})，请去找 Leader！", node.id);
            // 返回 gRPC 标准错误码 FailedPrecondition，告诉客户端找错人了
            return Err(Status::failed_precondition("我不是 Leader，请去寻找真正的王！"));
        }

        // 3. 我是 Leader！把客户端的命令抄写进我的小本本 (Log) 里
        let new_log_index = node.log.len() as u64 + 1; // 日志序号从 1 开始
        let entry = LogEntry {
            term: node.current_term,
            index: new_log_index,
            command_type: "SET".to_string(),
            key: req.key.clone(),
            value: req.value.clone(),
        };

        // 追加到数组末尾
        node.log.push(entry);
        node.commit_index = new_log_index;

        println!("📝 [Leader {}] 接收客户端 SET 请求，已记录到小本本 (Index: {}, Term: {})", 
                 node.id, new_log_index, node.current_term);
        
        // ⚠️ 极其重要：你看这里！我们把之前 db.set() 的代码删掉了！
        // 真正的 Raft 此时必须【阻塞等待】，直到这条日志通过心跳发给群众，并且收到过半数的赞成票，
        // 才能真正调用 db.set() 写入硬盘并返回给客户端。
        
        // 但为了先验证第一步，我们暂时先放行，直接返回 OK
        Ok(Response::new(SetResponse { success: true }))        
    }

    // 2. 处理网络过来的 Get 请求
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let req = request.into_inner();
        
        // 上锁获取访问权
        let mut db = self.db.lock().unwrap();
        
        match db.get(&req.key) {
            Some(value) => Ok(Response::new(GetResponse { found: true, value })),
            None => Ok(Response::new(GetResponse { found: false, value: vec![] })),
        }
    }

    // 3. 处理网络过来的 Delete 请求
    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        let req = request.into_inner();
        let mut db = self.db.lock().unwrap();
        
        db.delete(&req.key);
        
        Ok(Response::new(DeleteResponse { success: true }))
    }

    // 4. 处理网络过来的 Raft 拉票请求
    async fn request_vote(&self, request: Request<RequestVoteArgs>) -> Result<Response<RequestVoteReply>, Status> {
        let req = request.into_inner();
        println!("📩 [Raft 协议] 收到来自节点 {} 的拉票请求！(竞选第 {} 届 Leader)", req.candidate_id, req.term);

        // 现实中这里要检查对方的任期是不是比我大、数据是不是比我新。
        // 但为了验证网络层，我们目前“无脑同意”：
        println!("🗳️  投出神圣的一票：同意！");

        Ok(Response::new(RequestVoteReply {
            term: req.term,
            vote_granted: true, // 核心：给对方投赞成票！
        }))
    }

    // ==========================================
    // 👑 群众收到心跳的反应 (两阶段提交的第 1 阶段)
    // ==========================================
    async fn append_entries(&self, request: Request<AppendEntriesArgs>) -> Result<Response<AppendEntriesReply>, Status> {
        let req = request.into_inner();
        let mut node = self.raft.lock().unwrap();
        
        node.last_heartbeat = std::time::Instant::now(); 
        if node.role != Role::Follower { node.role = Role::Follower; }
        node.current_term = req.term; 

        // 👇 新增核心逻辑：抄写 Leader 的日志！
        // 简单粗暴版：如果 Leader 发来了日志，我就清空自己的，完全以 Leader 的为准！
        if !req.entries.is_empty() {
            // 只有当日志真的有变化时，我们才打印日志，避免每 50ms 疯狂刷屏
            if node.log.len() != req.entries.len() {
                println!("📥 收到 Leader {} 传来的 {} 条最新日志！正在同步到本地小本本...", 
                         req.leader_id, req.entries.len());
                
                node.log.clear(); // 撕掉旧本子
                for e in req.entries {
                    node.log.push(LogEntry {
                        term: e.term,
                        index: e.index,
                        command_type: e.command_type,
                        key: e.key,
                        value: e.value,
                    });
                }
                println!("✅ 日志同步完成！当前本地共有 {} 条未提交命令。", node.log.len());
            }
        }
        // 👇 群众听令：如果 Leader 说有新的生效命令，我也赶紧盖章！
        if req.leader_commit > node.commit_index {
            // 取 Leader 的印章和我自己小本本长度的较小值 (防止越界)
            node.commit_index = std::cmp::min(req.leader_commit, node.log.len() as u64);
        }

        Ok(Response::new(AppendEntriesReply {
            term: node.current_term,
            success: true,
        }))
    }
}


// ==========================================
// 真正的异步主函数：启动服务器！
// ==========================================
#[tokio::main] // 👈 启动 tokio 异步运行时
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 读取命令行参数。比如: cargo run -- 1 9527
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("启动参数错误！用法: cargo run -- <节点ID> <端口号>");
        std::process::exit(1);
    }
    
    let node_id: u32 = args[1].parse().unwrap();
    let port: u16 = args[2].parse().unwrap();
    let addr = format!("127.0.0.1:{}", port).parse()?;
    
    // 为了防止多个节点读写同一个数据文件产生冲突，我们把数据文件名也做个隔离
    // (注意：为了不改动太多底层代码，这里我们先假设之前你写的 MiniDB::new() 能处理文件名，
    //  如果在真实测试中，建议新建3个不同的目录，但现在为了看选举，我们暂时忽略底层文件冲突)

    println!("=== 初始化 Raft 节点 {} ===", node_id);
    let engine = MiniDB::new(); 
    let shared_db = Arc::new(Mutex::new(engine));

    let raft_node = RaftNode::new(node_id); 
    let shared_raft = Arc::new(Mutex::new(raft_node));

    // 启动后台选举定时器
    let timer_raft_ref = shared_raft.clone();
    tokio::spawn(async move {
        run_election_timer(timer_raft_ref, port).await;
    });
    // 👇 新增：启动后台心跳定时器！
    let heartbeat_raft_ref = shared_raft.clone();
    tokio::spawn(async move {
        run_heartbeat_timer(heartbeat_raft_ref).await;
    });

    // 👇 启动状态机应用器！把 raft 和 db 连在一起！
    let applier_raft_ref = shared_raft.clone();
    let applier_db_ref = shared_db.clone();
    tokio::spawn(async move {
        run_state_machine_applier(applier_raft_ref, applier_db_ref).await;
    });

    println!("🚀 MiniDB (Raft 节点 {}) 服务端正在监听: {}", node_id, addr);

    let service = MyMiniDbService { 
        db: shared_db,
        raft: shared_raft, 
    };

    println!("🚀 MiniDB (Raft 节点 {}) 服务端正在监听: {}", node_id, addr);
    tonic::transport::Server::builder()
        .add_service(MiniDbServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
