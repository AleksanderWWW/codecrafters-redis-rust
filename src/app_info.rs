use uuid::Uuid;

pub struct AppInfo {
    pub master: bool,
    pub master_replid: Uuid
}
