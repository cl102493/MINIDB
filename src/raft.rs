use std::time::Instant;
// 1. 定义节点的三种角色
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

// 2. 定义 Raft 节点的核心状态机
pub struct RaftNode {
    pub id: u32,     // 当前节点的唯一 ID (比如 1, 2, 3)
    pub role: Role,  // 当前的角色 (默认是 Follower)

    // === 持久化状态 (即使重启也不能丢，实际工程中要写进磁盘) ===
    pub current_term: u64,   // 当前的任期号 (类似总统的第几届)
    pub voted_for: Option<u32>, // 在当前任期内，我把票投给了谁？(防止一任投两票)


    // 👇 新增：Raft 日志复制的三大核心状态 👇
    // 1. 国王的小本本：保存了所有客户端发来的、但还不一定生效的命令
    pub log: Vec<LogEntry>, 
    
    // 2. 已经“拍板确认”可以落盘的最高日志索引 (多数派已经收到)
    pub commit_index: u64,  
    
    // 3. 已经真正调用 MiniDB 写进物理硬盘的最高日志索引
    pub last_applied: u64,
    
    // === 选举相关的易失性状态 ===
    pub votes_received: u32, // 作为候选人时，收到了多少张选票 (未来需要更改)

    pub last_heartbeat: Instant,
}

// ==========================================
// 👑 Raft 核心数据结构：日志条目 (Log Entry)
// ==========================================
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub term: u64,      // 这条日志是哪一届 Leader 接收的？(极其重要，用于解决日志冲突)
    pub index: u64,     // 这条日志在数组里的全局唯一序号 (比如第 100 条命令)

    // 真正要执行的命令内容 (比如 SET key value)
    pub command_type: String, // "SET" 或 "DELETE"
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl RaftNode {
    pub fn new(id: u32) -> Self {
        RaftNode {
            id,
            role: Role::Follower,
            current_term: 0,    // 游戏从第 0 届开始
            voted_for: None,   // 还没投票给任何人
            votes_received: 0,
            last_heartbeat: Instant::now(),

            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
        }
    }

    // 群众暴动：转变为候选人并准备拉票
    pub fn become_candidate(&mut self) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id); // 毫不犹豫地把票先投给自己
        self.votes_received = 1;
        println!("节点 {} 成为候选人，发起第 {} 届选举！", self.id, self.current_term);
    }
}
