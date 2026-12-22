pub(crate) fn route(provider: &str, model: &str) -> Result<(String, ox_ai::Api), String> {
    let (base, api) = match (ox_ai::providers::catalog::catalog_model(provider, model).ok().flatten(), ox_ai::get(provider)) {
        (Some(entry), _) => (entry.base_url, entry.api),
        (None, Some(known)) => (known.base_url.unwrap_or_default().to_owned(), known.api),
        (None, None) => return Err(format!("OXv0 has no native request adapter for provider {provider}")),
    };
    Ok((if provider == "google-vertex" { "https://aiplatform.googleapis.com".into() } else { base }, api))
}
