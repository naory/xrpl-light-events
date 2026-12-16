//! A small HTTP server for webhooks.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Request {
    pub path: String,
    /// Names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        let found = self.headers.iter().find(|(k, _)| k == name);
        found.map(|(_, v)| v.as_str())
    }
}

pub struct Server {
    pub url: String,
    pub requests: Arc<Mutex<Vec<Request>>>,
}

pub struct Reply {
    pub status: u16,
    pub headers: String,
    pub delay: Duration,
    pub body: String,
}

impl From<u16> for Reply {
    fn from(status: u16) -> Reply {
        Reply {
            status,
            headers: String::new(),
            delay: Duration::ZERO,
            body: String::new(),
        }
    }
}

impl Server {
    /// Answers request `n` (from 0) with `reply(n)`.
    pub fn start<R: Into<Reply>>(reply: impl Fn(usize) -> R + Send + 'static) -> Server {
        Server::answering(move |n, _| reply(n).into())
    }

    /// Answers with `reply(n, request)`.
    pub fn answering(reply: impl Fn(usize, &Request) -> Reply + Send + 'static) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests: Arc<Mutex<Vec<Request>>> = Arc::default();
        let seen = requests.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut conn = BufReader::new(conn.unwrap());
                let mut lines = Vec::new();
                loop {
                    let mut line = String::new();
                    if conn.read_line(&mut line).unwrap_or(0) <= 2 {
                        break;
                    }
                    lines.push(line.trim_end().to_owned());
                }
                let Some(first) = lines.first() else { continue };
                let path = first.split(' ').nth(1).unwrap().to_owned();
                let headers: Vec<(String, String)> = lines[1..]
                    .iter()
                    .filter_map(|l| l.split_once(": "))
                    .map(|(k, v)| (k.to_lowercase(), v.to_owned()))
                    .collect();
                let length = headers
                    .iter()
                    .find(|(k, _)| k == "content-length")
                    .map_or(0, |(_, v)| v.parse().unwrap());
                let mut body = vec![0; length];
                conn.read_exact(&mut body).unwrap();
                let request = Request {
                    path,
                    headers,
                    body: String::from_utf8(body).unwrap(),
                };
                let n = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(request.clone());
                    seen.len() - 1
                };
                let reply = reply(n, &request);
                std::thread::sleep(reply.delay);
                let head = format!(
                    "HTTP/1.1 {} X\r\nConnection: close\r\nContent-Length: {}\r\n{}\r\n{}",
                    reply.status,
                    reply.body.len(),
                    reply.headers,
                    reply.body
                );
                let _ = conn.get_mut().write_all(head.as_bytes());
            }
        });
        Server { url, requests }
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}
