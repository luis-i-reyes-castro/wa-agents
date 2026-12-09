import asyncio
import httpx
import json
import pytest

from base64 import b64encode
from cachetools import TTLCache

from wa_agents.agent import (
    AsyncTranscriptionAgent,
    TranscriptionAgent,
    TranscriptionAgentBase,
)
from wa_agents.case_handler_models import (
    AssistantMsg,
    HumanUserContentMsg,
    MediaObject,
)


MODEL = "openai/gpt-4o-mini-transcribe"


@pytest.fixture
def notes() :
    
    return [
        HumanUserContentMsg(
            id    = index,
            media = MediaObject( mime = "audio/ogg; codecs=opus", content = content),
        )
        for index, content in enumerate( [ b"first-voice-note", b"second-voice-note" ], 1)
    ]


@pytest.fixture(params = [ False, True ], ids = [ "sync", "async" ])
def invoke_transcription( request, monkeypatch) :
    
    monkeypatch.setenv( "OPENROUTER_API_KEY", "secret-test-key")
    monkeypatch.setattr(
        target = TranscriptionAgentBase,
        name   = "_stt_models",
        value  = TTLCache( maxsize = 4, ttl = 3600),
    )
    
    def invoke(
        messages,
        replies = None,
        *,
        model = MODEL,
        catalog = None,
        post_processors = (),
    ) :
        
        invoke.calls = []
        replies = list(replies or [ { "text" : "Hello" } ])
        catalog = catalog if catalog is not None else { "data" : [ { "id" : MODEL } ] }
        
        def respond(http_request) :
            
            invoke.calls.append(http_request)
            if http_request.method == "GET" :
                result = catalog
            else :
                result = replies.pop(0)
            if isinstance( result, httpx.Response) :
                return httpx.Response( result.status_code, content = result.content)
            return httpx.Response( 200, json = result)
        
        transport = httpx.MockTransport(respond)
        agent_type = AsyncTranscriptionAgent if request.param else TranscriptionAgent
        agent = agent_type( "transcriber", model)
        agent.post_processors = list(post_processors)
        
        if request.param :
            monkeypatch.setattr(
                "wa_agents.agent.AsyncClient",
                lambda **kwargs : httpx.AsyncClient( transport = transport, **(kwargs)),
            )
            result = asyncio.run(agent.transcribe( messages, origin = "test", debug = True))
        else :
            monkeypatch.setattr(
                "wa_agents.agent.Client",
                lambda **kwargs : httpx.Client( transport = transport, **(kwargs)),
            )
            result = agent.transcribe( messages, origin = "test", debug = True)
        
        return result
    
    return invoke


def test_single_transcription( invoke_transcription, notes, capsys) :
    
    result = invoke_transcription(
        notes[0],
        [ { "text" : " Hello ", "usage" : { "seconds" : 2.5, "cost" : 0.001 } } ],
        post_processors = [ str.upper ],
    )
    calls = invoke_transcription.calls
    body = json.loads(calls[1].content)
    encoded = b64encode(notes[0].media.content).decode()
    
    assert [ call.url.path for call in calls ] == [
        "/api/v1/audio/transcriptions/models", "/api/v1/audio/transcriptions",
    ]
    assert calls[1].headers["authorization"] == "Bearer secret-test-key"
    assert body == {
        "model" : MODEL, "input_audio" : { "data" : encoded, "format" : "ogg" },
    }
    assert result.text == "HELLO"
    assert result.agent == "transcriber"
    assert result.model == MODEL
    assert result.context == [ 1 ]
    assert result.origin == "test"
    assert result.usage.cost == 0.001
    assert result.usage.seconds == 2.5
    assert result.usage.total_tokens == 0
    assert result.usage.transcription_usage == [ { "seconds" : 2.5, "cost" : 0.001 } ]
    assert notes[0].text is None
    assert notes[0].media.content == b"first-voice-note"
    assert encoded not in capsys.readouterr().out
    restored = AssistantMsg.model_validate(result.model_dump( mode = "json"))
    assert restored.usage == result.usage


def test_multiple_notes_keep_order_and_sum_usage( invoke_transcription, notes) :
    
    result = invoke_transcription(notes, [
        {
            "text" : "First", "usage" : {
                "input_tokens" : 10, "output_tokens" : 2, "total_tokens" : 12,
                "seconds" : 2, "cost" : 0.01,
            },
        },
        {
            "text" : "Second", "usage" : {
                "input_tokens" : 20, "output_tokens" : 3, "seconds" : 3, "cost" : 0.02,
            },
        },
    ])
    bodies = [ json.loads(call.content) for call in invoke_transcription.calls[1:] ]
    
    assert [ body["input_audio"]["data"] for body in bodies ] == [
        b64encode(note.media.content).decode() for note in notes
    ]
    assert result.text == "First\n\nSecond"
    assert result.context == [ 1, 2 ]
    assert result.usage.prompt_tokens == 30
    assert result.usage.completion_tokens == 5
    assert result.usage.total_tokens == 35
    assert result.usage.cost == pytest.approx(0.03)
    assert result.usage.seconds == 5


def test_missing_usage_does_not_report_partial_cost_as_total( invoke_transcription, notes) :
    
    result = invoke_transcription(notes, [
        { "text" : "First", "usage" : { "seconds" : 2, "cost" : 0.01 } },
        { "text" : "Second" },
    ])
    
    assert result.usage.cost is None
    assert result.usage.seconds is None
    assert result.usage.transcription_usage == [ { "seconds" : 2, "cost" : 0.01 }, {} ]


def test_silence_keeps_billing( invoke_transcription, notes) :
    
    result = invoke_transcription(
        notes[0], [ { "text" : "  ", "usage" : { "cost" : 0.01 } } ],
    )
    
    assert result.text is None
    assert result.usage.cost == 0.01


def test_catalog_is_cached_across_instances( invoke_transcription, notes) :
    
    assert invoke_transcription(notes[0]).usage is None
    invoke_transcription(notes[0])
    
    assert [ call.method for call in invoke_transcription.calls ] == [ "POST" ]


def test_catalog_expires( invoke_transcription, notes, monkeypatch) :
    
    now = [ 0 ]
    cache = TTLCache( maxsize = 4, ttl = 3600, timer = lambda : now[0])
    monkeypatch.setattr( TranscriptionAgentBase, "_stt_models", cache)
    invoke_transcription(notes[0])
    now[0] = 3601
    invoke_transcription(notes[0])
    
    assert [ call.method for call in invoke_transcription.calls ] == [ "GET", "POST" ]


def test_non_stt_model_is_rejected_before_upload( invoke_transcription, notes) :
    
    with pytest.raises( ValueError, match = "not found in the public STT catalog") :
        invoke_transcription( notes[0], model = "openai/gpt-5-mini")
    assert [ call.method for call in invoke_transcription.calls ] == [ "GET" ]


@pytest.mark.parametrize( "catalog", [
    {}, { "data" : {} }, { "data" : [ None ] }, { "data" : [ {} ] },
    httpx.Response( 503, json = { "error" : "private-provider-error" }),
    httpx.Response( 200, text = "private-provider-error" ),
])
def test_invalid_catalog_is_not_cached( invoke_transcription, notes, catalog) :
    
    with pytest.raises( RuntimeError, match = "Invalid STT catalog response") as caught :
        invoke_transcription( notes[0], catalog = catalog)
    assert "private-provider-error" not in str(caught.value)
    assert len(invoke_transcription.calls) == 1
    assert not TranscriptionAgent._stt_models


@pytest.mark.parametrize( "bad_reply", [
    {}, [], { "text" : None }, { "text" : "ok", "error" : "private-provider-error" },
    { "text" : "ok", "usage" : [] }, { "text" : "ok", "usage" : { "cost" : -1 } },
    httpx.Response( 400, json = { "error" : "private-provider-error" }),
    httpx.Response( 200, text = "private-provider-error" ),
])
def test_error_stops_chain( invoke_transcription, notes, bad_reply) :
    
    with pytest.raises( RuntimeError, match = "Invalid transcription response") as caught :
        invoke_transcription( notes, [ bad_reply, { "text" : "Must not be called" } ])
    assert "private-provider-error" not in str(caught.value)
    assert len(invoke_transcription.calls) == 2


@pytest.mark.parametrize( "bad_message", [
    HumanUserContentMsg( text = "text only"),
    HumanUserContentMsg( media = MediaObject( mime = "image/png", content = b"image")),
    HumanUserContentMsg( media = MediaObject( mime = "audio/ogg", name = "not-loaded.ogg")),
])
def test_all_notes_are_validated_before_network( invoke_transcription, notes, bad_message) :
    
    with pytest.raises( ValueError, match = "must contain audio bytes") :
        invoke_transcription([ notes[0], bad_message ])
    assert invoke_transcription.calls == []


def test_empty_list_is_rejected( invoke_transcription) :
    
    with pytest.raises( ValueError, match = "No voice notes") :
        invoke_transcription([])
    assert invoke_transcription.calls == []


def test_fallback_models_are_not_silently_ignored( invoke_transcription, notes) :
    
    with pytest.raises( ValueError, match = "does not support fallback models") :
        invoke_transcription( notes[0], model = [ MODEL, "openai/whisper-1" ])
    assert invoke_transcription.calls == []
