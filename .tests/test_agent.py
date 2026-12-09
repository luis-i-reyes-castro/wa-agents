import asyncio
import httpx
import json
import pytest

from base64 import b64encode
from openai import (
    AsyncOpenAI,
    LengthFinishReasonError,
    OpenAI,
)
from openai.types.chat import ChatCompletion
from pydantic import BaseModel

from wa_agents.agent import Agent, AgentBase, AsyncAgent
from wa_agents.case_handler_models import (
    HumanUserContentMsg,
    MediaObject,
)


class CompletionOutput (BaseModel) :
    
    answer : str


@pytest.fixture(params = [ False, True ], ids = [ "sync", "async" ])
def invoke_completion( request, monkeypatch) :
    
    monkeypatch.setenv( "OPENROUTER_API_KEY", "test-secret-api-key")
    
    def invoke(
        body, *, output_st = None, tools = None, status = 200, **response_kwargs,
    ) :
        
        calls = []
        invoke.calls = calls
        
        def respond(http_request) :
            
            calls.append(http_request)
            if isinstance( body, str) :
                return httpx.Response( status, text = body)
            return httpx.Response(
                status, json = body, headers = { "x-request-id" : "request-test" },
            )
        
        transport = httpx.MockTransport(respond)
        agent_type = AsyncAgent if request.param else Agent
        agent = agent_type( "test", "openai/gpt-5-mini")
        agent.tools = tools or []
        kwargs = {
            "context"   : [],
            "output_st" : output_st,
            "debug"     : True,
            **(response_kwargs),
        }
        
        async def run_async() :
            
            async with AsyncOpenAI(
                api_key = "test-secret-api-key",
                http_client = httpx.AsyncClient(transport = transport),
                max_retries = 0,
            ) as client :
                monkeypatch.setattr( "wa_agents.agent.AsyncOpenAI", lambda **kw : client)
                return await agent.get_response(**(kwargs))
        
        if request.param :
            result = asyncio.run(run_async())
        else :
            with OpenAI(
                api_key = "test-secret-api-key",
                http_client = httpx.Client(transport = transport),
                max_retries = 0,
            ) as client :
                monkeypatch.setattr( "wa_agents.agent.OpenAI", lambda **kw : client)
                result = agent.get_response(**(kwargs))
        
        assert len(calls) == 1
        return result
    
    return invoke


@pytest.mark.parametrize( "output_st", [ None, "json", CompletionOutput ])
@pytest.mark.parametrize( "choices", [ {}, { "choices" : None }, { "choices" : [] } ])
def test_completion_without_choices( invoke_completion, output_st, choices) :
    
    with pytest.raises( RuntimeError, match = "no completion choices") as caught :
        invoke_completion( choices, output_st = output_st)
    assert "request-test" in str(caught.value)
    assert "In AgentBase._validate_completion_response:" in str(caught.value)


@pytest.mark.parametrize( "output_st", [ None, CompletionOutput ])
def test_http_200_provider_error_is_bounded_and_redacted( invoke_completion, output_st) :
    
    body = {
        "id" : "gen-test", "choices" : None,
        "error" : {
            "code" : 502,
            "message" : (
                "Provider unavailable test-secret-api-key Bearer private-token "
                "sk-or-v1-private " + "x" * 1000
            ),
            "metadata" : {
                "provider_name" : "Test Provider",
                "raw" : "private raw provider payload",
            },
        },
        "messages" : [ "private customer prompt" ],
    }
    with pytest.raises( RuntimeError, match = "OpenRouter returned an error") as caught :
        invoke_completion( body, output_st = output_st)
    error = str(caught.value)
    assert "502" in error
    assert "Test Provider" in error
    assert "Provider unavailable" in error
    assert "gen-test" in error
    assert "request-test" in error
    assert "<redacted>" in error
    for private in (
        "test-secret-api-key", "private-token", "sk-or-v1-private",
        "private raw provider payload", "private customer prompt",
    ) :
        assert private not in error
    assert len(error) < 1000


@pytest.mark.parametrize( "body, reason", [
    ( "<html>private gateway error</html>", "non-JSON" ),
    ( [], "non-object" ),
])
def test_invalid_completion_body( invoke_completion, body, reason) :
    
    with pytest.raises( RuntimeError, match = reason) as caught :
        invoke_completion( body, output_st = CompletionOutput)
    assert "private gateway error" not in str(caught.value)


@pytest.mark.parametrize( "output_st", [ None, "json", CompletionOutput ])
def test_valid_completion_still_uses_sdk_parser( invoke_completion, output_st) :
    
    text = json.dumps({ "answer" : "ok" })
    result = invoke_completion({
        "id" : "gen-test", "object" : "chat.completion",
        "created" : 0, "model" : "openai/gpt-5-mini",
        "choices" : [{
            "index" : 0, "finish_reason" : "stop",
            "message" : { "role" : "assistant", "content" : text },
        }],
    }, output_st = output_st)
    assert result.text == text
    if output_st is CompletionOutput :
        assert result.st_output == { "answer" : "ok" }


def test_truncated_completion_is_logged_before_sdk_rejects_it(
    invoke_completion, capsys,
) :
    
    with pytest.raises(LengthFinishReasonError) :
        invoke_completion({
            "id" : "gen-truncated", "object" : "chat.completion",
            "created" : 0, "model" : "openai/gpt-4.1-mini",
            "choices" : [{
                "index" : 0, "finish_reason" : "length",
                "message" : { "role" : "assistant", "content" : '{"answer":' },
            }],
            "usage" : {
                "prompt_tokens" : 100, "completion_tokens" : 256, "total_tokens" : 356,
            },
        }, output_st = CompletionOutput)
    output = capsys.readouterr().out
    assert "OPENROUTER API OUTPUT" in output
    assert "gen-truncated" in output
    assert "openai/gpt-4.1-mini" in output
    assert '"finish_reason": "length"' in output
    assert '"completion_tokens": 256' in output


def test_structured_parsing_still_rejects_non_strict_tools(invoke_completion) :
    
    with pytest.raises( ValueError, match = "is not strict") :
        invoke_completion(
            {}, output_st = CompletionOutput,
            tools = [{
                "type" : "function",
                "function" : {
                    "name" : "lookup", "parameters" : { "type" : "object" },
                },
            }],
        )


def build_agent() -> AgentBase :
    
    agent = AgentBase.__new__(AgentBase)
    agent.prompts_merged = None
    
    return agent


def test_build_messages_prefers_hydrated_media_content() -> None :
    
    image_content = b"hydrated-image"
    context = [
        HumanUserContentMsg(
            text  = "Describe this image.",
            media = MediaObject(
                mime    = "image/png",
                name    = "image.png",
                content = image_content,
            ),
        )
    ]
    agent = build_agent()
    
    agent.validate_get_response_args( context, True)
    messages = agent.build_messages(
        context,
        load_imgs = True,
    )
    
    expected_b64 = b64encode(image_content).decode("utf-8")
    assert messages[0]["content"][1] == {
        "type"      : "image_url",
        "image_url" : { "url" : f"data:image/png;base64,{expected_b64}" },
    }


def test_build_messages_uses_media_placeholder_without_image_loading() -> None :
    
    context = [
        HumanUserContentMsg(
            media = MediaObject(
                mime = "image/jpeg",
                name = "image.jpg",
            ),
        )
    ]
    agent = build_agent()
    
    agent.validate_get_response_args( context, False)
    messages = agent.build_messages( context, False)
    
    assert messages[0]["content"] == "[SYSTEM] Message includes media (image/jpeg)"


def test_validate_image_loading_requires_content() -> None :
    
    context = [
        HumanUserContentMsg(
            media = MediaObject(
                mime = "image/png",
                name = "image.png",
            ),
        )
    ]
    agent = build_agent()
    
    with pytest.raises( ValueError, match = "no image content was provided") :
        agent.validate_get_response_args( context, True)


def test_collect_response_keeps_usage_and_one_tool_call() -> None :
    
    agent = build_agent()
    agent.name = "main"
    agent.api  = "openrouter"
    agent.tools = []
    response = ChatCompletion.model_validate(
        {
            "id"      : "gen-1",
            "object"  : "chat.completion",
            "created" : 1,
            "model"   : "openai/gpt-5-nano",
            "choices" : [
                {
                    "index"         : 0,
                    "finish_reason" : "tool_calls",
                    "message"       : {
                        "role"       : "assistant",
                        "content"    : None,
                        "tool_calls" : [
                            {
                                "id"       : "call_1",
                                "type"     : "function",
                                "function" : {
                                    "name"      : "lookup",
                                    "arguments" : '{"q":"hola"}',
                                },
                            },
                        ],
                    },
                },
            ],
            "usage" : {
                "prompt_tokens"     : 10,
                "completion_tokens" : 4,
                "total_tokens"      : 14,
                "cost"              : 0.00012,
                "cost_details"      : { "upstream_inference_cost" : 0.0001 },
            },
        }
    )
    
    msg = agent.collect_response(
        response = response,
        context  = [],
        origin   = "test",
    )
    
    assert msg.model == "openai/gpt-5-nano"
    assert msg.finish_reason == "tool_calls"
    assert len(msg.tool_calls) == 1
    assert msg.tool_calls[0].name == "lookup"
    assert msg.tool_calls[0].input == { "q" : "hola" }
    assert msg.usage is not None
    assert msg.usage.cost == 0.00012
    assert msg.usage.prompt_tokens == 10
    dumped = msg.model_dump( mode = "json")["usage"]
    assert dumped["cost_details"]["upstream_inference_cost"] == 0.0001


@pytest.mark.parametrize( "load_audio", [ None, False, True ])
@pytest.mark.parametrize( "output_st", [ None, CompletionOutput ])
def test_audio_loading_is_opt_in( invoke_completion, capsys, load_audio, output_st) :
    
    audio = b"voice-bytes"
    message = HumanUserContentMsg(
        text  = "Transcribe this.",
        media = MediaObject( mime = "audio/ogg", content = audio),
    )
    kwargs = {} if load_audio is None else { "load_audio" : load_audio }
    result = invoke_completion(
        {
            "id"      : "gen-test",
            "object"  : "chat.completion",
            "created" : 0,
            "model"   : "test/audio-model",
            "choices" : [{
                "index"         : 0,
                "finish_reason" : "stop",
                "message"       : {
                    "role"    : "assistant",
                    "content" : '{"answer":"Buenos dias"}',
                },
            }],
        },
        context   = [ message ],
        output_st = output_st,
        **(kwargs),
    )
    http_request = invoke_completion.calls[0]
    content = json.loads(http_request.content)["messages"][0]["content"]
    audio_b64 = b64encode(audio).decode("utf-8")
    
    assert http_request.url.path.endswith("/chat/completions")
    assert result.text == '{"answer":"Buenos dias"}'
    assert content[0] == { "type" : "text", "text" : "Transcribe this." }
    if load_audio :
        assert content[1] == {
            "type"        : "input_audio",
            "input_audio" : { "data" : audio_b64, "format" : "ogg" },
        }
    else :
        assert content[1] == {
            "type" : "text",
            "text" : "[SYSTEM] Message includes media (audio/ogg)",
        }
        assert audio_b64 not in http_request.content.decode()
    assert audio_b64 not in capsys.readouterr().out
    assert message.text == "Transcribe this."
    assert message.media.content == audio


@pytest.mark.parametrize( "mime, audio_format", [
    ( "audio/ogg", "ogg" ),
    ( "audio/mpeg", "mp3" ),
    ( "audio/mp4", "m4a" ),
    ( "audio/x-wav", "wav" ),
    ( "audio/flac", "flac" ),
])
def test_audio_format( mime, audio_format) :
    
    context = [ HumanUserContentMsg( media = MediaObject( mime = mime, content = b"audio")) ]
    messages = build_agent().build_messages(
        context    = context,
        load_imgs  = False,
        load_audio = True,
    )
    
    assert messages[0]["content"][0]["input_audio"]["format"] == audio_format


@pytest.mark.parametrize( "load_imgs", [ False, True ])
@pytest.mark.parametrize( "load_audio", [ False, True ])
def test_image_and_audio_flags_are_independent( load_imgs, load_audio) :
    
    context = [
        HumanUserContentMsg( media = MediaObject( mime = "image/png", content = b"image")),
        HumanUserContentMsg( media = MediaObject( mime = "audio/ogg", content = b"audio")),
        HumanUserContentMsg( media = MediaObject( mime = "audio/ogg", name = "unloaded.ogg")),
    ]
    agent = build_agent()
    agent.validate_get_response_args(
        context    = context,
        load_imgs  = load_imgs,
        load_audio = load_audio,
    )
    messages = agent.build_messages(
        context    = context,
        load_imgs  = load_imgs,
        load_audio = load_audio,
    )
    
    if load_imgs :
        assert messages[0]["content"][0]["type"] == "image_url"
    else :
        assert messages[0]["content"] == "[SYSTEM] Message includes media (image/png)"
    if load_audio :
        assert messages[1]["content"][0]["type"] == "input_audio"
    else :
        assert messages[1]["content"] == "[SYSTEM] Message includes media (audio/ogg)"
    assert messages[2]["content"] == "[SYSTEM] Message includes media (audio/ogg)"


@pytest.mark.parametrize( "content", [ None, b"" ])
def test_audio_loading_requires_bytes( invoke_completion, content) :
    
    message = HumanUserContentMsg(
        media = MediaObject( mime = "audio/ogg", name = "note.ogg", content = content),
    )
    with pytest.raises( ValueError, match = "no audio content was provided") :
        invoke_completion( {}, context = [ message ], load_audio = True)
    assert invoke_completion.calls == []
