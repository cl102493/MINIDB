use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};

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
fn main() {
    // 【第一部分：写入数据 (为了确保有数据，我们再写一条新的)】
    let mut file_append = OpenOptions::new()
        .create(true)
        .append(true)
        .open("minidb.data")
        .expect("无法打开文件");

    let new_record = LogRecord {
        key: "database".as_bytes().to_vec(),
        value: "minidb".as_bytes().to_vec(),
        rec_type: RecordType::Normal,
    };
    file_append.write_all(&new_record.encode()).unwrap();

    // 【第二部分：读取数据 (见证奇迹的时刻)】
    println!("--- 开始从文件中恢复数据 ---");
    // 用只读模式打开文件
    let mut file_read = File::open("minidb.data").expect("无法打卡文件进行读取");
    let mut count = 0;

    // 写一个死循环，不断地从文件里读数据，直到读出 None (文件末尾)
    loop {
        match LogRecord::read_from(&mut file_read) {
            Ok(Some(record)) => {
                count += 1;
                let key_str = String::from_utf8_lossy(&record.key);
                let val_str = String::from_utf8_lossy(&record.value);
                println!(
                    "第 {} 条记录: Key='{}', Value='{}', Type={:?}",
                    count, key_str, val_str, record.rec_type
                );
            }
            Ok(None) => {
                println!("--- 文件读取完毕，共恢复了 {} 条记录！ ---", count);
                break;
            }
            Err(e) => {
                println!("读取文件时发生错误: {:?}", e);
                break;
            }
        }
    }
}


