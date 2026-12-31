//! Common Actix setup for handler tests. Each test supplies its own route set.
//! Requests with custom headers, peer addresses or raw bodies stay explicit.

use std::future::Future;

use actix_http::Request;
use actix_web::{
    dev::{Service, ServiceResponse},
    test::{self, TestRequest},
    web, App, Error,
};
use serde::{de::DeserializeOwned, Serialize};

pub(crate) async fn app<T: 'static>(
    data: T,
    routes: fn(&mut web::ServiceConfig),
) -> impl Service<Request, Response = ServiceResponse, Error = Error> {
    test::init_service(App::new().app_data(data).configure(routes)).await
}

pub(crate) fn get(uri: &str) -> Request {
    TestRequest::get().uri(uri).to_request()
}

pub(crate) fn post_json(uri: &str, body: impl Serialize) -> Request {
    TestRequest::post().uri(uri).set_json(body).to_request()
}

pub(crate) fn put_json(uri: &str, body: impl Serialize) -> Request {
    TestRequest::put().uri(uri).set_json(body).to_request()
}

pub(crate) fn patch_json(uri: &str, body: impl Serialize) -> Request {
    TestRequest::patch().uri(uri).set_json(body).to_request()
}

// Exercise the same Actix service as a hand-built request. Methods return
// the untouched response unless the caller explicitly requests JSON.
// Build the request immediately, even when the test polls the service later.
pub(crate) trait TestApp<B: actix_web::body::MessageBody + 'static>:
    Service<Request, Response = ServiceResponse<B>, Error = Error> + Sized
{
    fn get(&self, uri: &str) -> impl Future<Output = ServiceResponse<B>> + '_ {
        test::call_service(self, get(uri))
    }

    fn get_json<T: DeserializeOwned + 'static>(&self, uri: &str) -> impl Future<Output = T> + '_ {
        test::call_and_read_body_json(self, get(uri))
    }

    fn post_json(
        &self,
        uri: &str,
        body: impl Serialize,
    ) -> impl Future<Output = ServiceResponse<B>> + '_ {
        test::call_service(self, post_json(uri, body))
    }

    fn put_json(
        &self,
        uri: &str,
        body: impl Serialize,
    ) -> impl Future<Output = ServiceResponse<B>> + '_ {
        test::call_service(self, put_json(uri, body))
    }

    fn patch_json(
        &self,
        uri: &str,
        body: impl Serialize,
    ) -> impl Future<Output = ServiceResponse<B>> + '_ {
        test::call_service(self, patch_json(uri, body))
    }
}

impl<B, T> TestApp<B> for T
where
    B: actix_web::body::MessageBody + 'static,
    T: Service<Request, Response = ServiceResponse<B>, Error = Error>,
{
}
