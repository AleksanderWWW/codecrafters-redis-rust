use crate::parser::Op;

pub struct TxState {
    alive: bool,
    op_queue: Vec<Op>
}

impl TxState {
    pub fn new() -> TxState {
        TxState { alive: false, op_queue: vec![] }
    }

    pub fn is_alive(&self) -> bool {
        return self.alive
    }

    pub fn begin(&mut self) -> () {
        self.alive = true
    }

    pub fn end(&mut self) -> () {
        self.alive = false
    }

    pub fn enqueue(&mut self, op: Op) -> () {
        self.op_queue.push(op);
    }
}
