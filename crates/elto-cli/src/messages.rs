use std::fmt;

pub enum MessageKey {
    TaskStart { name: String },
    ProcessingObject { object: String },
    TableCompleted { table: String, rows: usize },
    PlanOnly {
        task: String,
        source: String,
        target: String,
        batch_size: usize,
        objects_count: usize,
        tables: Vec<String>,
    },
    DriverMissingSymbol {
        path: String,
        symbol: String,
    },
    InvalidUriScheme {
        uri: String,
    },
    ConnectionFailed {
        side: &'static str,
        scheme: String,
        details: String,
    },
    AuthenticationFailed {
        details: String,
    },
    TableNotFound {
        table: String,
        details: String,
    },
    PermissionDenied {
        details: String,
    },
    GenericActionableError {
        action: String,
        details: String,
    },
}

impl MessageKey {
    pub fn render(&self) -> String {
        match self {
            Self::TaskStart { name } => format!("task {name}"),
            Self::ProcessingObject { object } => object.clone(),
            Self::TableCompleted { table, rows } => format!("{table}: {rows} rows"),
            Self::PlanOnly {
                task,
                source,
                target,
                batch_size,
                objects_count,
                tables,
            } => format!(
                "plan task={task} source={source} target={target} batch_size={batch_size} objects={objects_count} tables={tables:?}"
            ),
            Self::DriverMissingSymbol { path, symbol } => format!(
                "error: driver at '{path}' is missing expected entry point '{symbol}'. ensure the library is a valid elto driver."
            ),
            Self::InvalidUriScheme { uri } => format!(
                "error: invalid uri '{uri}'. expected format 'scheme://path_or_connection_string'."
            ),
            Self::ConnectionFailed { side, scheme, details } => format!(
                "error: unable to connect to {side} database ({scheme}). details: {details}. verify endpoint, port, host accessibility, and network connection."
            ),
            Self::AuthenticationFailed { details } => format!(
                "error: authentication failed. details: {details}. verify username, password, or security credentials."
            ),
            Self::TableNotFound { table, details } => format!(
                "error: table '{table}' not found or inaccessible. details: {details}. verify table name spelling and database user permissions."
            ),
            Self::PermissionDenied { details } => format!(
                "error: permission denied or file access error. details: {details}. verify file read/write permissions and path validity."
            ),
            Self::GenericActionableError { action, details } => format!(
                "error: failed to {action}. details: {details}."
            ),
        }
    }
}

impl fmt::Display for MessageKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.render())
    }
}

pub fn format_error_actionable(err: &anyhow::Error) -> String {
    let raw = format!("{err:#}");
    let raw_lower = raw.to_ascii_lowercase();

    if raw_lower.contains("missing '://'") || raw_lower.contains("empty uri scheme") {
        return MessageKey::InvalidUriScheme { uri: raw }.render();
    }

    if raw_lower.contains("failed to load driver library") || raw_lower.contains("no such file or directory") && raw_lower.contains("libelto_") {
        return MessageKey::GenericActionableError {
            action: "load driver library".to_string(),
            details: format!("{raw}. ensure the driver exists in ./drivers or next to the elto binary"),
        }.render();
    }

    if raw_lower.contains("missing elto_init symbol") {
        return MessageKey::DriverMissingSymbol {
            path: "driver library".to_string(),
            symbol: "elto_init".to_string(),
        }.render();
    }

    if raw_lower.contains("login failed") || raw_lower.contains("password authentication failed") || raw_lower.contains("access denied") {
        return MessageKey::AuthenticationFailed { details: raw }.render();
    }

    if raw_lower.contains("connection refused") || raw_lower.contains("could not connect") || raw_lower.contains("timed out") || raw_lower.contains("timeout") {
        return MessageKey::ConnectionFailed {
            side: "database",
            scheme: "endpoint".to_string(),
            details: raw,
        }.render();
    }

    if raw_lower.contains("no such table") || raw_lower.contains("relation") && raw_lower.contains("does not exist") || raw_lower.contains("invalid object name") {
        return MessageKey::TableNotFound {
            table: "specified table".to_string(),
            details: raw,
        }.render();
    }

    if raw_lower.contains("permission denied") || raw_lower.contains("read-only") {
        return MessageKey::PermissionDenied { details: raw }.render();
    }

    MessageKey::GenericActionableError {
        action: "execute task".to_string(),
        details: raw,
    }.render()
}
