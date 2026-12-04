pub struct ParsingError {
    kind: ParsingErrorKind,
    msg: String,
}

impl ParsingError {
    pub fn new(kind: ParsingErrorKind, msg: String) -> ParsingError {
        ParsingError { kind, msg }
    }

    pub fn kind(&self) -> ParsingErrorKind {
        self.kind
    }

    pub fn msg(&self) -> String {
        self.msg.clone()
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ParsingErrorKind {
    ConversionError,
    MalformedMessageError,
    ArgumentError,
}
