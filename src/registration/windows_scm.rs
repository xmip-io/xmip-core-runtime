//! What the Windows Service Control Manager is told about a definition: the
//! `sc.exe create` arguments, and the settings that finish the registration
//! after it. Pure, as the rest of `registration` is; applying it is the
//! installer's (`xmip-service --install`).

use net::pipe::ENDPOINT_VALUE;

use super::{ServiceDefinition, quoted};

/// The `sc.exe create` arguments for this definition.
///
/// Returned as arguments rather than as a command line, so a caller passes them
/// to the process API without quoting anything. Each option is two arguments,
/// its name with the `=` and then its value, as `sc.exe` reads its own: typed
/// `start= auto` is two of them, and `"start= auto"` handed over as one is
/// refused, "Invalid start= field" (2026-11-21, the first node installed on a
/// fresh Windows Server). `binPath=` is the one place Windows requires the
/// executable and its arguments to be one value.
#[must_use]
pub fn windows_service_arguments(definition: &ServiceDefinition) -> Vec<String> {
    let mut binary = quoted(&definition.executable);

    for argument in &definition.arguments {
        binary.push(' ');
        binary.push_str(&quoted(argument));
    }

    let mut arguments = vec![
        String::from("create"),
        definition.name.clone(),
        String::from("binPath="),
        binary,
        String::from("DisplayName="),
        definition.display_name.clone(),
        String::from("start="),
        String::from("auto"),
    ];

    if let Some(user) = &definition.service_identity {
        arguments.push(String::from("obj="));
        arguments.push(user.clone());
    }

    arguments
}

/// What finishes a Windows registration after `sc.exe create`, each a
/// program and its arguments: the description, which `create` cannot set,
/// and the environment where the definition has one — the service's own
/// `Environment` value, which the Service Control Manager hands the process
/// and no other program sees — and the local endpoint the node serves, by
/// which a surface knows the pipe is this service's whatever it is named
/// ([`ENDPOINT_VALUE`]). Each is written again as a node is installed again,
/// and goes with its service.
#[must_use]
pub fn windows_service_settings(definition: &ServiceDefinition) -> Vec<(String, Vec<String>)> {
    let mut settings = vec![(
        String::from("sc.exe"),
        vec![
            String::from("description"),
            definition.name.clone(),
            definition.description.clone(),
        ],
    )];

    let key = format!(
        r"HKLM\SYSTEM\CurrentControlSet\Services\{}",
        definition.name
    );
    let mut value = |name: &str, kind: &str, data: String| {
        let arguments = ["add", &key, "/v", name, "/t", kind, "/d", &data, "/f"];
        settings.push((
            String::from("reg.exe"),
            arguments.map(String::from).to_vec(),
        ));
    };
    if let Some(endpoint) = &definition.local {
        value(ENDPOINT_VALUE, "REG_SZ", endpoint.clone());
    }

    if !definition.environment.is_empty() {
        let variables = definition
            .environment
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("\\0");
        value("Environment", "REG_MULTI_SZ", variables);
    }

    settings
}
