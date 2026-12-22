use std::time::Duration;
use tyke_core::{Client, Request, Response, Router, Server};
use tyke_transport::os::ServerOptions;

fn main() {
    let mut router = Router::new();
    router.add("/api/demo/echo", |req| {
        Response::ok(&req.meta.msg_uuid, req.content.clone())
    });

    let _server = Server::start("demo", router, ServerOptions::default()).unwrap();

    let mut client = Client::connect("demo").unwrap();
    let req = Request::new("/api/demo/echo").with_content(b"hello".to_vec());
    let resp = client.call(&req, Duration::from_secs(5)).unwrap();
    assert_eq!(resp.content, b"hello");
}
