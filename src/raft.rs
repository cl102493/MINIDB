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

    // 这里未来还会加入 Raft Log 数组...
    
    // === 选举相关的易失性状态 ===
    pub votes_received: u32, // 作为候选人时，收到了多少张选票 (未来需要更改)

    pub last_heartbeat: Instant,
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
