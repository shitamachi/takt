use super::{Error, Result};
use std::task::{Context, Poll};
use tonic::{
    body::Body,
    codegen::{
        Service,
        http::{HeaderValue, Request, Response, header::AUTHORIZATION},
    },
    transport::Channel,
};

/// Opaque authenticated transport used by raw generated RPC clients.
#[derive(Clone)]
#[non_exhaustive]
pub struct RpcChannel {
    channel: Channel,
    authorization: Option<HeaderValue>,
}

pub(super) fn authorization(token: Option<String>) -> Result<Option<HeaderValue>> {
    token
        .map(|token| {
            let mut value =
                HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Invalid)?;
            value.set_sensitive(true);
            Ok(value)
        })
        .transpose()
}

impl RpcChannel {
    pub(super) fn new(channel: Channel, authorization: Option<HeaderValue>) -> Self {
        Self {
            channel,
            authorization,
        }
    }
}

impl Service<Request<Body>> for RpcChannel {
    type Response = Response<Body>;
    type Error = tonic::transport::Error;
    type Future = <Channel as Service<Request<Body>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        if let Some(value) = &self.authorization {
            request.headers_mut().insert(AUTHORIZATION, value.clone());
        }
        self.channel.call(request)
    }
}
