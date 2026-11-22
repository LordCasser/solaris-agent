//! 通过 `AgentServer::create` 验证 Provider 地址和 Chat 网关配置的声明期校验。
//!
//! 根 model-catalog 合同要求以 `invalid-provider-url` 拒绝非法地址，Rust 的
//! 字符级规则针对原始串。校验通过的声明原样交给协议层。
//!
//! URL 解析器会修复一部分形态。`http://@h/` 的空用户信息在解析后不可见，
//! `http:/example` 把第一段路径提升成 host，`\` 被读成分隔符，DEL、C1、NBSP
//! 被百分号编码，host 位置的
//! U+200B–U+200E 与 U+FEFF 被直接丢弃(`https://h\u{200b}x/v1` 到 host `hx`)。
//! 经其中任何一种修复进来的地址,发到线上的都不是部署写的那个,修复后的结果也
//! 不再显示原因,所以它们按原始串拒绝。
//!
//! 语言差异:断言经公开装配入口 `AgentServer::create` 观察(三语言同码
//! `invalid-provider-url`),并用 `url` crate 复述协议层实际会组合出的地址。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, Error, GenerationChannel, ModelStream, Protocol, ServerOptions,
    define_generation_channel,
};
use uuid::Uuid;

/// 一份宿主书写的 provider 声明,baseUrl 任意。
fn declaration(base_url: Value) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-baseurl-{}", Uuid::new_v4()));
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// 装配一份声明:用真实入口,因此也断言拒绝发生在建目录之前。
fn assemble(data_dir: &Path, base_url: Value) -> Result<AgentServer, Error> {
    assemble_with(
        data_dir,
        declaration(base_url),
        Arc::new(Recording::default()),
    )
}

/// 装配并注入协议替身，供测试读取它收到的请求。
fn assemble_with(
    data_dir: &Path,
    provider: Value,
    protocol: Arc<Recording>,
) -> Result<AgentServer, Error> {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
}

#[track_caller]
fn refused(base_url: Value) {
    refused_provider(declaration(base_url), "invalid-provider-url");
}

/// 声明被拒时返回指定结构化错误，且尚未创建数据目录或派发请求。
#[track_caller]
fn refused_provider(provider: Value, code: &str) {
    let data_dir = TempDir::new();
    let protocol = Arc::new(Recording::default());
    match assemble_with(data_dir.path(), provider.clone(), Arc::clone(&protocol)) {
        Ok(_) => panic!("the declaration must be refused for {provider}"),
        Err(error) => assert_eq!(
            (error.code.as_str(), error.status),
            (code, 400),
            "{provider}"
        ),
    }
    assert!(!data_dir.path().exists(), "{provider}");
    assert!(protocol.requests.lock().unwrap().is_empty(), "{provider}");
}

/// 接受一份声明,返回装配出的服务(调用方负责 `close`)。
#[track_caller]
fn admitted(base_url: &str) -> (TempDir, AgentServer) {
    let data_dir = TempDir::new();
    let server = match assemble(data_dir.path(), json!(base_url)) {
        Ok(server) => server,
        Err(error) => panic!("{base_url} must be admitted, got {error:?}"),
    };
    (data_dir, server)
}

/// 一份声明校验的判定;只有本文件的案例生成函数需要它。
fn admits(base_url: &Value) -> bool {
    let data_dir = TempDir::new();
    match assemble(data_dir.path(), base_url.clone()) {
        Ok(server) => {
            drop(server);
            true
        }
        Err(error) => {
            assert_eq!(error.code, "invalid-provider-url", "{base_url}");
            false
        }
    }
}

/// 协议替身:装配只校验声明、不派发,因此它只需存在。
#[derive(Default)]
struct Recording {
    requests: Mutex<Vec<Value>>,
}

#[async_trait]
impl Protocol for Recording {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

/// 解析器的一份结果,用来说明"解析成功不等于该接受"。
fn parsed(base_url: &str) -> url::Url {
    url::Url::parse(base_url).expect("the parser repairs this address instead of refusing it")
}

/// 协议层实际组合出的地址(补 `/` 后再解析并 join);失败即组合不是全的。
fn compose(base_url: &str) -> Result<url::Url, url::ParseError> {
    let mut base = base_url.to_owned();
    if !base.ends_with('/') {
        base.push('/');
    }
    url::Url::parse(&base)?.join("chat/completions")
}

#[tokio::test]
async fn gateway_declarations_reach_the_protocol_verbatim() {
    let mut exact = declaration(Value::Null);
    exact.as_object_mut().unwrap().remove("baseUrl");
    exact["endpoint"] = json!({
        "url": "https://gateway.example.test/custom/chat%2Fsend",
        "query": {"api-version": "2026-11-19", "空 白": "&=é", "empty": ""},
        "headers": {"X_Tenant!": "North America", "X-Deployment": "~stable"},
    });
    exact["auth"] = json!({"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"});

    let mut base = declaration(json!("https://gateway.example.test/v1"));
    base["endpoint"] = json!({"query": {}, "headers": {"X-Tenant": "a"}});
    base["auth"] = json!({"scheme": "x-api-key", "credentialRef": "key", "header": "X-API-Key"});
    let mut default_key = base.clone();
    default_key["auth"] = json!({"scheme": "x-api-key", "credentialRef": "key"});

    for provider in [exact, base, default_key] {
        let data_dir = TempDir::new();
        let protocol = Arc::new(Recording::default());
        let server = assemble_with(data_dir.path(), provider.clone(), Arc::clone(&protocol))
            .expect("gateway declaration should assemble");
        let session = server
            .create_session(
                "gen",
                &Uuid::new_v4().to_string(),
                json!({"namespace": "t", "id": "a"}),
                None,
            )
            .await
            .unwrap();
        session.submit("r1", "hello").unwrap().wait().await;
        server.close().await;
        let requests = protocol.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["provider"], provider);
    }
}

#[test]
fn gateway_requires_exactly_one_valid_address() {
    let mut both = declaration(json!("https://gateway.example.test/v1"));
    both["endpoint"] = json!({"url": "https://gateway.example.test/chat"});
    refused_provider(both.clone(), "invalid-provider-url");
    both["baseUrl"] = Value::Null;
    refused_provider(both, "invalid-provider-url");

    let mut missing = declaration(Value::Null);
    missing.as_object_mut().unwrap().remove("baseUrl");
    refused_provider(missing.clone(), "invalid-provider-url");
    missing["endpoint"] = json!({"query": {"api-version": "latest"}});
    refused_provider(missing.clone(), "invalid-provider-url");
    for url in [
        Value::Null,
        json!(42),
        json!("ftp://gateway.example.test/chat"),
        json!("https://@gateway.example.test/chat"),
        json!("https://gateway.example.test/chat?"),
        json!("https://gateway.example.test/chat#"),
        json!("https://gateway.example.test/chat "),
    ] {
        let mut provider = missing.clone();
        provider["endpoint"]["url"] = url;
        refused_provider(provider, "invalid-provider-url");
    }
}

#[test]
fn gateway_rejects_invalid_endpoint_shapes() {
    for endpoint in [
        Value::Null,
        json!([]),
        json!({"URL": "https://gateway.example.test/chat"}),
        json!({"query": null}),
        json!({"query": []}),
        json!({"query": {"": "value"}}),
        json!({"query": {"api-version": 1}}),
        json!({"headers": null}),
        json!({"headers": [["X-Tenant", "a"]]}),
        json!({"headers": {"X-Tenant": true}}),
    ] {
        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["endpoint"] = endpoint;
        refused_provider(provider, "invalid-endpoint");
    }
}

#[test]
fn gateway_rejects_invalid_and_conflicting_static_headers() {
    for headers in [
        json!({"X-Tenant": "a", "x-tenant": "b"}),
        json!({"aPI-kEy": "key-value"}),
        json!({"X-API-Key": "key-value"}),
        json!({"Bad:Name": "value"}),
        json!({"": "value"}),
        json!({"X-Tenant": ""}),
        json!({"X-Tenant": " leading"}),
        json!({"X-Tenant": "trailing "}),
        json!({"X-Tenant": "line\r\nbreak"}),
        json!({"X-Tenant": "with\ttab"}),
        json!({"X-Tenant": "non-ASCII é"}),
        json!({"X-Tenant": "DEL\u{7f}"}),
    ] {
        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["auth"] =
            json!({"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"});
        provider["endpoint"] = json!({"headers": headers});
        refused_provider(provider, "invalid-endpoint");
    }
}

#[test]
fn gateway_reserves_protocol_and_authorization_headers() {
    for name in [
        "Authorization",
        "Content-Type",
        "Accept",
        "Host",
        "Content-Length",
        "Transfer-Encoding",
        "Connection",
        "Proxy-Connection",
        "Proxy-Authorization",
        "Keep-Alive",
        "TE",
        "Trailer",
        "Upgrade",
        "Expect",
    ] {
        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["endpoint"] = json!({"headers": {(name): "value"}});
        refused_provider(provider, "invalid-endpoint");

        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["auth"] = json!({"scheme": "x-api-key", "credentialRef": "key", "header": name});
        refused_provider(provider, "invalid-auth");
    }
}

#[test]
fn gateway_rejects_invalid_auth_headers_and_preserves_required_fields() {
    for header in [
        Value::Null,
        json!(42),
        json!(""),
        json!("Api Key"),
        json!("Api:Key"),
        json!("clé"),
        json!("Cookie"),
        json!("Set-Cookie"),
    ] {
        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["auth"] = json!({"scheme": "x-api-key", "credentialRef": "key", "header": header});
        refused_provider(provider, "invalid-auth");
    }
    for auth in [
        json!({"scheme": "bearer", "credentialRef": "key", "header": "Api-Key"}),
        json!({"scheme": "x-api-key", "header": "Api-Key"}),
        json!({"scheme": "x-api-key", "credentialRef": "", "header": "Api-Key"}),
        json!({"credentialRef": "key", "header": "Api-Key"}),
        json!({"scheme": "basic", "credentialRef": "key"}),
        json!({"scheme": "x-api-key", "credentialRef": "key", "Header": "Api-Key"}),
    ] {
        let mut provider = declaration(json!("https://gateway.example.test/v1"));
        provider["auth"] = auth;
        refused_provider(provider, "invalid-auth");
    }
}

#[test]
fn a_c0_control_or_space_is_refused() {
    // 解析器裁掉首尾空白、丢掉内部的 tab/换行、把路径内空格百分号编码,而协议
    // 层用原始串组合地址,`http://h ` 与 `http://h\u{1f}` 在那里连解析都失败。
    for base_url in [
        "http://h ",
        "http://h\u{1f}",
        " http://api.example.test/v1",
        "http://api.example.test/v1\t",
        "http://api.example.test/v1\n",
        "http://api.example.test/v1\r",
        "http://api.example.test/v1\u{0}",
        "http://exam\u{1}ple.test/v1",
        " ",
    ] {
        // 前两条在解析结果里看不到 defects:`http://h ` 就是 host `h`、path `/`。
        refused(json!(base_url));
    }
    // 判定边界:U+0021 起不再属于 C0/空格。
    assert!(admits(&json!("http://h/v1!")));
}

#[test]
fn a_base_url_without_an_authority_is_refused_instead_of_becoming_a_host() {
    for base_url in [
        "http:/example",
        "http:h/v1",
        "http:///example",
        "https:///h",
        "//h/v1",
        "/v1",
        "example.test/v1",
        "https://",
        "mailto:a@b",
        // 没有 `//authority`,但路径里还出现 `://`:先找第一个 `://` 的读法会把
        // scheme 读成 `http:h/v1`、把 authority 读成 `x`,凭空认出并不存在的那
        // 一段。scheme 的形状检查是唯一挡住它的规则。
        "http:h//x://y",
        "http:h/v1://x",
        "http:example.test//x://y",
        "h/v1://x",
    ] {
        refused(json!(base_url));
    }
    // `http:/example` 解析成功,host 是 `example`:解析成功正是不能用作接受依据
    // 的原因——typo 变成对另一台机器的请求。
    let url = parsed("http:/example");
    assert_eq!(url.host_str(), Some("example"));
    assert_eq!(url.path(), "/");
}

#[test]
fn a_zero_width_character_is_refused_although_the_host_silently_drops_it() {
    for character in ['\u{200b}', '\u{200c}', '\u{200d}', '\u{200e}', '\u{feff}'] {
        for base_url in [
            format!("https://h/v1{character}"),
            format!("https://h/{character}v1"),
            format!("https://h{character}x/v1"),
            format!("https://{character}h/v1"),
        ] {
            refused(json!(base_url));
        }
    }
    // host 位置的 U+200B 与 U+FEFF 被解析器直接丢弃:`https://h\u{200b}x/v1`
    // 到达的是 host `hx`——一台部署从未命名的机器,且没有任何报错。
    assert_eq!(parsed("https://h\u{200b}x/v1").host_str(), Some("hx"));
    assert_eq!(parsed("https://h\u{feff}x/v1").host_str(), Some("hx"));
    // 紧邻的 U+200A 与 U+2010 不在合同列出的范围里,保持可接受。
    assert!(admits(&json!("https://h/v1\u{200a}")));
    assert!(admits(&json!("https://h/v1\u{2010}")));
}

#[test]
fn a_backslash_del_c1_or_no_break_space_is_refused() {
    for base_url in [
        "https://h/v1\\evil",
        "https://h.example\\evil/v1",
        "https://\\evil/v1",
        "https://h\\evil/v1",
        "https://h\\",
        "http:\\\\h\\v1",
    ] {
        refused(json!(base_url));
    }
    for character in ['\u{7f}', '\u{80}', '\u{85}', '\u{9f}', '\u{a0}'] {
        for base_url in [
            format!("https://h/v1{character}"),
            format!("http://h/{character}v1"),
            format!("https://h{character}/v1"),
        ] {
            refused(json!(base_url));
        }
    }
    // 反斜杠被读成路径分隔符,DEL/NBSP 被百分号编码:发到线上的都不是声明的
    // 那个地址。
    assert_eq!(parsed("https://\\evil/v1").host_str(), Some("evil"));
    assert_eq!(parsed("https://h/v1\\evil").path(), "/v1/evil");
    assert_eq!(parsed("https://h/v1\u{7f}").path(), "/v1%7F");
    assert_eq!(parsed("https://h/v1\u{a0}").path(), "/v1%C2%A0");
    // 边界:U+007E 与 U+00A1 起不在本条款范围内。
    assert!(admits(&json!("https://h/v1~")));
    assert!(admits(&json!("https://h/v1\u{a1}")));
}

#[test]
fn an_illegal_percent_escape_is_refused_instead_of_reaching_the_server_as_text() {
    for base_url in [
        "https://h/v1%",
        "https://h/v1%2",
        "https://h/v1%zz",
        "https://h/v1%2G",
        "https://h/v1%G2",
        "https://h/v1%20%",
        "https://h/v1%a",
    ] {
        // 这些全部解析成功:WHATWG 把非法转义原样留作文本。
        assert!(
            url::Url::parse(base_url).is_ok(),
            "{base_url} parses, leaving the escape as text"
        );
        refused(json!(base_url));
    }
    // 完整的两位十六进制转义是允许交给协议层的形式,且不被解码或重编码。
    for base_url in [
        "https://h/v1%20",
        "https://h/v1%2F",
        "https://h/v1%af",
        "https://h/v1%AF",
        "https://h/a%20b%2Fc",
    ] {
        assert!(admits(&json!(base_url)), "{base_url} is admitted");
    }
}

#[test]
fn userinfo_query_and_fragment_are_refused_including_the_empty_ones() {
    // 空用户信息在解析后不可见。纯分隔符引入的空 query 与 fragment 也不允许。
    for base_url in [
        "http://@h/",
        "http://@h/v1",
        "http://:@h/v1",
        "https://user@h/v1",
        "https://user:pass@h/v1",
        "https://h/v1?",
        "https://h/v1#",
        "https://h?",
        "https://h#",
        "https://h/v1?#",
        "https://h/v1?key=1",
        "https://h/v1#frag",
        "https://h/v1?a#b",
    ] {
        refused(json!(base_url));
    }
    let empty_userinfo = parsed("http://@h/");
    assert_eq!(
        (empty_userinfo.username(), empty_userinfo.password()),
        ("", None)
    );
    // 路径里的 `@` 不是 userinfo。
    assert!(admits(&json!("https://h/v1@x")));
}

#[test]
fn an_out_of_range_port_a_non_http_scheme_or_a_non_string_is_refused() {
    for base_url in [
        "https://h:65536/v1",
        "https://h:99999/v1",
        "https://h:abc/v1",
        "https://:8443/v1",
        "ftp://h/v1",
        "file:///tmp/v1",
        "javascript:alert(1)",
        "data:text/plain,v1",
        "",
        "not a url",
        "://x",
        "http://[::1",
    ] {
        refused(json!(base_url));
    }
    for base_url in [Value::Null, json!(42), json!({}), json!([])] {
        refused(base_url);
    }
    // 端口上限本身合法。
    assert!(admits(&json!("https://example.test:65535/v1")));
}

#[test]
fn a_non_ascii_host_is_admitted_as_an_idn_address() {
    // 合同明文要求 host 位置的非 ASCII 字符保持可接受:按字符集正向收敛会误伤
    // 合法的国际化地址。
    for base_url in [
        "https://münchen.example/v1",
        "https://例え.example/v1",
        "https://xn--e1afmkfd.xn--p1ai/v1",
        "https://пример.example/v1",
    ] {
        assert!(admits(&json!(base_url)), "{base_url} is an IDN address");
        let (data_dir, server) = admitted(base_url);
        drop((data_dir, server));
    }
    // 解析器把它 punycode 化,但声明按原始串拒绝判定,不做这层收敛。一个按原始
    // 串限定 ASCII 的读法(最容易被写成的"收敛")会误伤下面这些地址,所以这个
    // 测试同时证明该读法不被采用。
    let idn = parsed("https://münchen.example/v1");
    assert_eq!(idn.host_str(), Some("xn--mnchen-3ya.example"));
    assert_eq!(idn.as_str(), "https://xn--mnchen-3ya.example/v1");
    for base_url in ["https://münchen.example/v1", "https://例え.example/v1"] {
        assert!(
            base_url.chars().any(|character| !character.is_ascii()),
            "{base_url} is non-ASCII on the raw string"
        );
    }
}

#[test]
fn an_admitted_base_url_is_kept_verbatim_and_composes_the_declared_path() {
    // 合同要求合法地址原样保留用于组合:不重新序列化、不转小写、不做 punycode、
    // 不补百分号编码。
    for base_url in [
        "https://api.example.test/v1",
        "http://127.0.0.1:8080/v1",
        "https://[::1]:8080/v1",
        "https://api.example.test/v1/",
        "https://api.example.test",
        "http://example.test/v1//",
        "HTTPS://EXAMPLE.TEST/V1",
        "https://example.test/v1%20",
        "https://example.test/v1%2F",
        "https://example.test/v1;p",
        "https://example.test:65535/v1",
        "https://example.test/v1!$&'()*+,;=",
        "https://münchen.example/v1",
        "https://h/v1@x",
    ] {
        let (data_dir, server) = admitted(base_url);
        // 组合出的地址保留声明的 authority 与路径前缀,并落到 chat/completions。
        let composed = compose(base_url).expect("an admitted address must compose");
        let declared = parsed(base_url);
        // 协议层先补一个 `/` 再 join,因此组合路径就是声明路径加一节。
        let prefix = match declared.path().ends_with('/') {
            true => declared.path().to_owned(),
            false => format!("{}/", declared.path()),
        };
        assert_eq!(composed.host_str(), declared.host_str(), "{base_url}");
        assert_eq!(composed.port(), declared.port(), "{base_url}");
        assert_eq!(
            composed.path(),
            format!("{prefix}chat/completions"),
            "{base_url}"
        );
        assert_eq!((composed.query(), composed.fragment()), (None, None));
        drop((data_dir, server));
    }
}

#[test]
fn no_address_the_declaration_yields_throws_in_the_protocol_layer() {
    // 拒绝存在的原因:接受即蕴含组合是全的。协议层在原始串上补 `/` 再解析并
    // join,这里对同一批候选地址逐条断言——凡被接受者,组合都不失败。变异语料:
    // 每个 Latin-1 码点加结构字符插在合法地址的四个位置,再加契约点名的修复形态。
    let bases = [
        "https://h.example/v1",
        "http://h/",
        "https://h:8080/v1",
        "https://münchen.example/v1",
    ];
    let mut characters: Vec<char> = (0u32..=0xff).filter_map(char::from_u32).collect();
    characters.extend([
        '\u{2028}', '\u{2029}', '\u{feff}', '\u{fffd}', '\u{ad}', '\u{200b}', '\u{200d}',
        '\u{200e}', '\u{3000}', '%', '&', '@', ':', '?', '#', '\\', '/', '[', ']',
    ]);
    let mut corpus: Vec<String> = Vec::new();
    // 合同逐条点名的形态先入语料:插入法在 `http://h/` 的端口位只会落成
    // `http://h/ `(解析器裁掉尾空格),落在 scheme 里的又会先变成不可解析,
    // 所以"端口后带空格且无尾斜杠"这类必须显式给出。
    for seed in [
        "http://h ",
        "http://h\u{1f}",
        "http://h \u{1f}",
        "https://h\u{200b}x/v1",
        "https://h\u{feff}/v1",
        "https://h/v1\u{200b}",
        "http:/example",
        "http://@h/",
        "https://h/v1\\evil",
        "https://h/v1%",
        "https://h/v1?",
        "https://h/v1#",
        "https://h:65536/v1",
    ] {
        corpus.push(seed.to_owned());
    }
    for base in bases {
        for character in &characters {
            corpus.push(format!("{base}{character}"));
            corpus.push(format!("{character}{base}"));
            corpus.push(format!("{}{character}{}", &base[..8], &base[8..]));
            corpus.push(format!("{}{character}{}", &base[..4], &base[4..]));
        }
        for suffix in [
            "?", "#", "?#", "?a", "#a", "@", ":@", "%", "%2", "%zz", "%2g", ":65536", ":abc", ":/",
            "//",
        ] {
            corpus.push(format!("{base}{suffix}"));
            corpus.push(format!("{}{suffix}", base.replace("h", "u:p@h")));
        }
    }
    let mut accepted = 0;
    for base_url in &corpus {
        if !admits(&json!(base_url)) {
            continue;
        }
        accepted += 1;
        assert!(
            compose(base_url).is_ok(),
            "{base_url} admitted but threw in the protocol layer"
        );
    }
    // 一条都没接受的运行会空过断言。
    assert!(accepted > 1000, "corpus admitted only {accepted} addresses");
}
#[test]
fn the_corpus_proves_why_the_guards_exist() {
    // 语料合法性的正控:合同点名的形态里确实有"解析成功、组合却抛"的取值。若
    // 没有它们,上一条的"接受即蕴含组合是全的"会空过——接受面为空时全称断言
    // 恒真。
    for base_url in ["http://h ", "http://h\u{1f}"] {
        assert!(
            url::Url::parse(base_url).is_ok(),
            "{base_url} parses, so a parsed check alone admits it"
        );
        assert!(
            compose(base_url).is_err(),
            "{base_url} composes, so this corpus cannot prove the guard"
        );
    }
}

#[tokio::test]
async fn an_admitted_address_reaches_the_protocol_verbatim() {
    // 拒绝只针对非法集合:合法声明照常装配、派发,协议层收到的就是声明的字符串
    // ——不重新序列化、不 punycode、不去尾斜杠,也没有别的就近规范。
    for base_url in [
        "https://api.example.test/v1/",
        "https://münchen.example/v1",
        "HTTPS://EXAMPLE.TEST/V1",
    ] {
        let data_dir = TempDir::new();
        let protocol = Arc::new(Recording::default());
        let provider = declaration(json!(base_url));
        let server = match assemble_with(data_dir.path(), provider, Arc::clone(&protocol)) {
            Ok(server) => server,
            Err(error) => panic!("{base_url} must assemble, got {error:?}"),
        };
        let session = server
            .create_session(
                "gen",
                &Uuid::new_v4().to_string(),
                json!({"namespace": "t", "id": "a"}),
                None,
            )
            .await
            .unwrap();
        session.submit("r1", "hello").unwrap().wait().await;
        server.close().await;
        let requests = protocol.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "{base_url}");
        assert_eq!(requests[0]["provider"]["baseUrl"], base_url);
    }
}
