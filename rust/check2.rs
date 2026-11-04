fn verdict(raw: &str) -> String {
    let u = match url::Url::parse(raw) { Ok(u) => u, Err(e) => return format!("REJECT parse {}", e) };
    let host = u.host_str().is_some_and(|h| !h.is_empty());
    let clean = u.username().is_empty() && u.password().is_none() && u.query().is_none() && u.fragment().is_none();
    if !host || !clean || !matches!(u.scheme(), "http" | "https") { return "REJECT rules".to_owned(); }
    format!("ACCEPT host={:?}", u.host_str())
}
fn main() {
    for c in ["https://h/v1?","https://h/v1#","https://h/v1","http:/example","http:example","https://h/v1 ","http://h:99999/v1","https://@h/v1","https://:8443/v1","HTTPS://H/V1"] {
        println!("{:<22} -> {}", format!("{:?}", c), verdict(c));
    }
}
