mod non_stream;
mod prepare;
mod selected;
mod stream;

use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};

use crate::{app_state::AppState, error::AppError, handlers::llm_compat::activation};
use bamboo_llm::api::models::ChatCompletionRequest;

pub async fn chat_completions(
    app_state: web::Data<AppState>,
    http: HttpRequest,
    req: web::Json<ChatCompletionRequest>,
) -> Result<HttpResponse, AppError> {
    if activation::requested(&http) {
        let completion = activation::completion_requested(&http);
        let stream = req.stream.unwrap_or(false);
        let include_usage = req
            .stream_options
            .as_ref()
            .is_some_and(|options| options.include_usage);
        if req.model != "bamboo-agent"
            || !req.messages.is_empty()
            || req.tools.as_ref().is_some_and(|tools| !tools.is_empty())
            || req.tool_choice.is_some()
            || (stream && !completion)
            || (req.stream_options.is_some() && (!completion || !stream))
            || !req.parameters.is_empty()
        {
            let message = if completion {
                "Completion activation requires model=bamboo-agent, empty messages/tools and stream=true for stream options"
            } else {
                "Receipt activation requires model=bamboo-agent, empty messages/tools and no generation or streaming options"
            };
            return Ok(activation::error(
                StatusCode::BAD_REQUEST,
                "unsupported_bamboo_activation_body",
                message,
            ));
        }
        if completion {
            return Ok(selected::complete(app_state, http, stream, include_usage).await);
        }
        return Ok(activation::activate(app_state, http).await);
    }
    let forward_id = uuid::Uuid::new_v4().to_string();
    let stream = req.stream.unwrap_or(false);
    let prepared = prepare::prepare_chat_request(&app_state, req.into_inner()).await?;
    let forwarded = prepared.start(&app_state, forward_id, stream).await?;
    if stream {
        Ok(stream::respond(app_state, forwarded))
    } else {
        non_stream::respond(app_state, forwarded).await
    }
}
