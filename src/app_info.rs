use uuid::Uuid;

pub struct AppInfo {
    pub port: String,
    pub master: bool,
    pub master_replid: Uuid,
    pub master_host: String,
    pub master_port: String,
}
