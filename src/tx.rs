use crate::{handlers::{EntryArc, exec_op, make_simple_array_message}, parser::Op};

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

    pub fn discard(&mut self) -> () {
        self.end();
        self.op_queue.clear();
    }

    pub fn enqueue(&mut self, op: Op) -> () {
        self.op_queue.push(op);
    }

    pub async fn exec_all(&mut self, arr_value: EntryArc) -> String {
        let mut results: Vec<String> = vec!();
        let ops = std::mem::take(&mut self.op_queue);
        for op in ops {
            let res = exec_op(op, arr_value.clone()).await;
            results.push(res);
        };
        make_simple_array_message(results)
    }
}
