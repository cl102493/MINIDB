use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};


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
    pub fn read_from(file: &mut File) -> Result<Option<LogRecord>, io::Error> {
        let mut type_buf = [0u8; 1];
        match file.read_exact(&mut type_buf) {
            Ok(_) => {}
            Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e), 
        }

        let rec_type = if type_buf[0] == 0 {
            RecordType::Normal
        } else {
            RecordType::Deleted
        };

        let mut key_len_buf = [0u8; 4];
        file.read_exact(&mut key_len_buf)?;
        let key_len = u32::from_le_bytes(key_len_buf) as usize;

        let mut val_len_buf = [0u8; 4];
        file.read_exact(&mut val_len_buf)?;
        let val_len = u32::from_le_bytes(val_len_buf) as usize;

        let mut key = vec![0u8; key_len];
        file.read_exact(&mut key)?;

        let mut value = vec![0u8; val_len];
        file.read_exact(&mut value)?;

        Ok(Some(LogRecord {
            key,
            value,
            rec_type,
        }))
    }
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

        // 1. 扫描当前目录，找出所有的 .data 文件
        let mut file_ids = Vec::new();
        if let Ok(entries) = fs::read_dir(".") {
            for entry in entries.flatten() {
                // 获取文件名 (比如 "0001.data")
                let file_name = entry.file_name().into_string().unwrap();
                if file_name.ends_with(".data") {
                    // 把 ".data" 砍掉，只留前面的数字 "0001"，然后解析成 u32 数字
                    let id_str = file_name.trim_end_matches(".data");
                    if let Ok(id) = id_str.parse::<u32>() {
                        file_ids.push(id);
                    }
                }
            }
        }

        // 2. 🌟 极其重要：对文件 ID 进行从小到大的排序！
        // 这样才能保证先恢复旧数据，再用新数据覆盖它。
        file_ids.sort();

        // 3. 遍历每一个文件，重放日志重建 HashMap
        for &file_id in &file_ids {
            let file_name = format!("{:04}.data", file_id);
            println!("🔄 正在扫盘恢复文件: {}", file_name);

            if let Ok(mut file) = File::open(&file_name) {
                let mut current_offset = 0;
                // 循环读取文件里的每一条记录
                loop {
                    let mut header = [0u8; 9];
                    // 尝试读取头部。如果碰到了 UnexpectedEof，说明文件读完了，跳出循环！
                    match file.read_exact(&mut header) {
                        Ok(_) => {}
                        Err(ref e) if  e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                        Err(e) => panic!("恢复数据是读取失败: {}", e),
                    }

                    let rec_type = header[0];
                    // 将字节切片转换回 u32 数字 (需要引入 try_into 避免越界报错)
                    let key_len = u32::from_le_bytes(header[1..5].try_into().unwrap()) as usize;
                    let val_len = u32::from_le_bytes(header[5..9].try_into().unwrap()) as usize;

                    // 计算这条数据在磁盘上的总大小
                    let total_size = (9 + key_len + val_len) as u32;

                     // 读取真实的 Key (因为 HashMap 需要存 Key)
                    let mut key = vec![0u8; key_len];
                    file.read_exact(&mut key).expect("读取 Key 失败");
                    // ⚡️ 黑科技：跳过 Value！
                    // 我们不需要把 Value 读进内存，直接让文件游标往前跳过 val_len 个字节
                    file.seek(SeekFrom::Current(val_len as i64)).expect("跳过value失败");

                    if rec_type == 0 {
                        index.insert(key, LogRecordPos {
                        file_id: 1,
                        offset: current_offset,
                        size: total_size,
                        });
                    } else {
                        index.remove(&key);
                    }
                    current_offset += total_size as u64;
                }

                // 4. 更新活跃文件状态。扫到最后一个文件时，它就是我们的活跃文件！
                active_file_id = file_id;
                active_file_offset = current_offset;
            } 

        }

        // // 1. 尝试以【只读模式】打开文件，用于恢复数据。
        // // 如果文件不存在（比如第一次运行），这里就不会报错，而是直接跳过恢复逻辑。
        // if let Ok(mut file) = File::open("0001.data") {
        //     println!("检测到历史数据,正在创建内存index");
        //     loop {
        //         let current_offset = active_file_offset;
        //         let mut header = [0u8;9];

        //         // 尝试读取头部。如果碰到了 UnexpectedEof，说明文件读完了，跳出循环！
        //         match file.read_exact(&mut header) {
        //             Ok(_) => {}
        //             Err(ref e) if  e.kind() == std::io::ErrorKind::UnexpectedEof => break,
        //             Err(e) => panic!("恢复数据是读取失败: {}", e),
        //         }

        //         //解析头部信息
        //         let rec_type = header[0];
        //         // 将字节切片转换回 u32 数字 (需要引入 try_into 避免越界报错)
        //         let key_len = u32::from_le_bytes(header[1..5].try_into().unwrap()) as usize;
        //         let val_len = u32::from_le_bytes(header[5..9].try_into().unwrap()) as usize;

        //         // 计算这条数据在磁盘上的总大小
        //         let total_size = (9 + key_len + val_len) as u32;
                
        //         // 读取真实的 Key (因为 HashMap 需要存 Key)
        //         let mut key = vec![0u8; key_len];
        //         file.read_exact(&mut key).expect("读取 Key 失败");

        //         // ⚡️ 黑科技：跳过 Value！
        //         // 我们不需要把 Value 读进内存，直接让文件游标往前跳过 val_len 个字节
        //         file.seek(SeekFrom::Current(val_len as i64)).expect("跳过value失败");

        //         if rec_type == 0 {
        //             index.insert(key, LogRecordPos {
        //                 file_id: 1,
        //                 offset: current_offset,
        //                 size: total_size,
        //             });
        //         } else {
        //             index.remove(&key);
        //         }
        //         // 更新偏移量，准备读下一条
        //         active_file_offset += total_size as u64;
        //     }
        // }

        // 2. 恢复完成后，我们再以【追加模式】打开文件，准备迎接新的写入
        // let file = OpenOptions::new()
        //     .create(true)
        //     .append(true)
        //     .open("0001.data")
        //     .expect("无法打开活跃文件");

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

}


// ================= 3. 测试运行 =================
fn main() {
    println!("=== 模拟数据库服务断电后重启 ===");
    // 这里会触发我们刚才写的 read_dir 和 sort 逻辑，去读取你之前留下的 0001, 0002, 0003.data...
    let mut db = MiniDB::new(); 

    println!("\n=== 跨文件查询测试 ===");
    // 试试跨越多个文件读取之前的数据 (不用重新 db.set)
    if let Some(val) = db.get(b"key_2") {
        println!("读取 key_2 成功: {}", String::from_utf8_lossy(&val));
    } else {
        println!("读取 key_2 失败：找不到数据！");
    }

    if let Some(val) = db.get(b"key_9") {
        println!("读取 key_9 成功: {}", String::from_utf8_lossy(&val));
    } else {
        println!("读取 key_9 失败：找不到数据！");
    }
    // let mut db = MiniDB::new();
    // println!("--- 开始高频写入数据 ---");
    // for i in 1..10 {
    //     let key = format!("key_{}", i);
    //     let value = format!("这是一段比较长的测试数据，用来快速撑爆100字节的限制_编号_{}", i);
        
    //     db.set(key.into_bytes(), value.into_bytes());
    // }

    // println!("--- 写入完成 ---");
    // println!("\n--- 测试跨文件读取 ---");
    // // 试试读取第一条数据 (它肯定在旧文件里)
    // if let Some(val) = db.get(b"key_1") {
    //     println!("读取 key_1 成功: {}", String::from_utf8_lossy(&val));
    // }
    // // 试试读取最后一条数据 (它肯定在新文件里)
    // if let Some(val) = db.get(b"key_10") {
    //     println!("读取 key_10 成功: {}", String::from_utf8_lossy(&val));
    //}   
}


