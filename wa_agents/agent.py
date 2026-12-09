"""
Agent Classes
"""

import os

from abc import ABC
from base64 import b64encode
from cachetools import TTLCache
from copy import deepcopy
from httpx import (
    AsyncClient,
    Client,
    Response,
)
from openai import (
    AsyncOpenAI,
    OpenAI,
)
from openai.types.chat import (
    ChatCompletion,
    ParsedChatCompletion,
)
from pathlib import Path
from pydantic import BaseModel
from re import (
    match,
    sub,
)
from typing import (
    Any,
    Callable,
    Literal,
    cast,
)

from sofia_utils.io import (
    load_file_as_string,
    load_json_file,
    load_json_string,
    write_to_json_string,
)
from sofia_utils.printing import (
    get_qualname as here,
    print_sep,
)

from .case_handler_models import (
    AssistantMsg,
    BasicMsg,
    HumanContentMsg,
    MediaObject,
    Message,
    OpenRouterCompletionUsage,
    StructuredDataMsg,
    ToolCall,
    ToolResultsMsg,
)


class OpenRouterChatCompletion (ChatCompletion) :
    
    usage : OpenRouterCompletionUsage | None = None


class OpenRouterParsedChatCompletion (ParsedChatCompletion) :
    
    usage : OpenRouterCompletionUsage | None = None


class AgentBase (ABC) :
    """
    Shared OpenRouter agent behavior \\
    Provides prompt/tool loading, request formatting, and response parsing.
    """
    
    # =====================================================================================
    # SHARED CONSTRUCTOR AND LOADERS
    # =====================================================================================
    
    API_DATA_PATTERN = r"^([\w\.:-]+)/([\w\.:-]+)$"
    BASE_URL         = "https://openrouter.ai/api/v1"
    
    def __init__(
        self,
        name   : str,
        models : str | list[str],
        *,
        api_key_name : str = "OPENROUTER_API_KEY",
    ) -> None :
        """
        Configure the agent for OpenRouter model fallback order \\
        Args:
            name         : Friendly name to attach to generated responses
            models       : One OpenRouter model string or ordered model fallback list
            api_key_name : Environment variable containing the OpenRouter API key
        """
        self.api_key = os.getenv(api_key_name)
        if not self.api_key :
            raise RuntimeError(
                f"In {here()}: OpenRouter API key env var '{api_key_name}' was not found"
            )
        
        if isinstance( models, str) :
            models = [models]
        
        if not (
            models
            and isinstance( models, list)
            and all( isinstance( m, str) for m in models )
            and all( bool( match( self.API_DATA_PATTERN, m) ) for m in models )
        ) :
            raise ValueError(f"In {here()}: Invalid argument '{models}'")
        
        self.name            = name
        self.api             = "openrouter"
        self.model           = models[0]
        self.model_fallbacks = models[1:]
        
        self.prompts         : list[str]  = []
        self.prompts_merged  : str | None = None
        self.tools           : list[Any]  = []
        self.client          : Any | None = None
        self.post_processors : list[ Callable[ [str], str] ] = []
        
        return
    
    def load_prompts(
        self,
        list_prompt_paths : list[ str | Path | dict ],
    ) -> None :
        """
        Load prompt snippets from strings, paths or replacement dicts \\
        Args:
            list_prompt_paths : Sequence with file names, paths or replacement dicts.
            For replacement dicts, keys `path` and `replace` are required;
            key `path` must be a file name (`str`) or path (`Path`), and
            key `replace` must be a dict mapping strings to strings.
        """
        for prompt_obj in list_prompt_paths :
            
            if (
                isinstance( prompt_obj, ( str, Path)) and
                ( prompt_as_str := load_file_as_string(prompt_obj) )
            ) :
                self.prompts.append(prompt_as_str)
            
            elif (
                isinstance( prompt_obj, dict)               and
                ( prompt_path   := prompt_obj.get("path") ) and
                isinstance( prompt_path, ( str, Path))      and
                ( prompt_as_str := load_file_as_string(prompt_path) )
            ) :
                replacements = prompt_obj.get("replace")
                if (
                    isinstance( replacements, dict) and
                    all(
                        ( isinstance( key, str) and isinstance( val, str) )
                        for key, val in replacements.items()
                    )
                ) :
                    for key, val in replacements.items() :
                        prompt_as_str = prompt_as_str.replace( key, val)
                else :
                    raise ValueError(
                        f"In {here()}: Prompt path '{str(prompt_path)}' "
                        f"is assigned to invalid replacements dict '{str(replacements)}'."
                    )
                
                self.prompts.append(prompt_as_str)
            
            # Else raise exception
            else :
                raise ValueError(
                    f"In {here()}: Argument has an invalid item of "
                    f"type '{type(prompt_obj)}'; contents: '{str(prompt_obj)}'."
                )
        
        return
    
    def load_tools(
        self,
        list_tool_paths : list[ str | Path ],
    ) -> None :
        """
        Load JSON tool schemas \\
        Args:
            list_tool_paths : JSON files with either dict or list payloads
        """
        
        for tool_file in list_tool_paths :
            tool_file_content = load_json_file(tool_file)
            
            if isinstance( tool_file_content, dict) :
                self.tools.append(tool_file_content)
            
            elif isinstance( tool_file_content, list) :
                self.tools.extend(tool_file_content)
            
            else :
                raise ValueError(
                    f"In {here()}: Argument has an invalid item with "
                    f"path '{tool_file}' and content of "
                    f"type '{type(tool_file_content).__name__}'"
                )
        
        return
    
    def merge_prompts(self) -> None :
        """
        Merge loaded prompts into a single system message separated by blanks
        """
        
        # Merge prompts (adding 1-2 extra newlines between prompts)
        if self.prompts :
            self.prompts_merged = ""
            # Process and append all prompts except last one
            for prompt_str in self.prompts[:-1] :
                if prompt_str.endswith("\n") :
                    self.prompts_merged += ( prompt_str + "\n" )
                else :
                    self.prompts_merged += ( prompt_str + "\n\n" )
            # Append last prompt
            self.prompts_merged += self.prompts[-1]
        
        return
    
    # =====================================================================================
    # SHARED RESPONSE HELPERS
    # =====================================================================================

    def validate_get_response_args(
        self,
        context    : list[Message],
        load_imgs  : bool,
        load_audio : bool = False,
    ) -> None :
        """
        Validate get_response arguments \\
        Args:
            context    : Message history to serialize
            load_imgs  : Whether images should be loaded into the request
            load_audio : Whether audio should be loaded into the request
        """
        media_flags = ( ( "image", load_imgs), ( "audio", load_audio) )
        
        for ( media_type, enabled) in media_flags :
            if not enabled :
                continue
            
            has_content = any(
                (
                    ( isinstance( message, HumanContentMsg)           ) and
                    ( message.media                                   ) and
                    ( message.media.mime.startswith(f"{media_type}/") ) and
                    ( isinstance( message.media.content, bytes)       ) and
                    ( bool(message.media.content)                     )
                )
                for message in context
            )
            if not has_content :
                raise ValueError(
                    f"In {here()}: Requested {media_type} loading but "
                    f"no {media_type} content was provided."
                )
        
        return
    
    def debug_print(
        self,
        mode : Literal[ "input", "output"],
        data : Any,
        client_call : str | None = None,
    ) -> None :
        """
        Pretty-print API payloads/responses for debugging sessions \\
        Args:
            mode        : Either 'input' or 'output'
            data        : JSON payload or Pydantic model to print
            client_call : Helpful string with the client call being made
        """
        header = f"{self.api.upper()} API {mode.upper()}"
        if client_call :
            header = f"{header} [Client call: {client_call}()]"
        
        print_sep()
        print(header)
        
        if isinstance( data, BaseModel) :
            data = data.model_dump( mode = "json")
        
        elif isinstance( data, dict) :
            
            data = deepcopy(data)
            if "input_audio" in data :
                data["input_audio"]["data"] = "<REDACTED>"
            
            for message in data.get( "messages", []) :
                content = message.get("content")
                if isinstance( content, list) :
                    for part in content :
                        if part.get("type") == "input_audio" :
                            part["input_audio"]["data"] = "<REDACTED>"
            
            output_st = data.get("response_format")
            if (
                ( isinstance( output_st, type)          ) and
                ( issubclass( output_st, BaseModel)     )
            ) :
                data = {
                    **(data),
                    "response_format" : output_st.model_json_schema(),
                }
        
        print_sep()
        print(write_to_json_string( data, redact_data_uris = True))
        
        return
    
    def build_messages(
        self,
        context    : list[Message],
        load_imgs  : bool,
        load_audio : bool = False,
    ) -> list[dict] :
        """
        Serialize message context into OpenRouter chat messages \\
        Args:
            context    : Message history to serialize
            load_imgs  : Whether to include user-provided images
            load_audio : Whether to include user-provided audio
        Returns:
            List of chat completion messages
        """
        messages : list[dict] = []
        
        # Add system message if prompts are available
        if self.prompts_merged :
            messages.append( { "role" : "system", "content" : self.prompts_merged } )
        
        # Populate messages from context
        for message in context :
            
            # -----------------------------------------------------------------------------
            # CASE 1: BASIC MESSAGE SUBCLASS (I.E., MESSAGE WITH TEXT AND/OR MEDIA)
            if isinstance( message, BasicMsg) :
                msg = {
                    "role"    : message.role,
                    "content" : [],
                }
                # PROCESS TEXT
                if isinstance( message, BasicMsg) and message.text :
                    msg["content"].append(
                        {
                            "type" : "text",
                            "text" : message.text,
                        }
                    )
                elif isinstance( message, StructuredDataMsg) :
                    msg["content"].append(
                        {
                            "type" : "text",
                            "text" : message.as_text(),
                        }
                    )
                elif isinstance( message, AssistantMsg) and message.st_output :
                    msg["content"].append(
                        {
                            "type" : "text",
                            "text" : write_to_json_string(
                                message.st_output,
                                indent = None,
                            ),
                        }
                    )
                
                # PROCESS IMAGES AND AUDIO
                if isinstance( message, HumanContentMsg) and message.media :
                    media = message.media
                    if (
                        load_imgs                      and
                        media.mime.startswith("image") and
                        ( image_bin := media.content ) and
                        isinstance( image_bin, bytes)
                    ) :
                        image_b64 = b64encode(image_bin).decode("utf-8")
                        msg["content"].append(
                            {
                                "type"      : "image_url",
                                "image_url" : {
                                    "url" : f"data:{media.mime};base64,{image_b64}"
                                },
                            }
                        )
                    elif (
                        ( load_audio                        ) and
                        ( media.mime.startswith("audio/")   ) and
                        ( isinstance( media.content, bytes) ) and
                        ( bool(media.content)               )
                    ) :
                        msg["content"].append(
                            {
                                "type"        : "input_audio",
                                "input_audio" : self.build_audio_input(media),
                            }
                        )
                    else :
                        msg["content"].append(
                            {
                                "type" : "text",
                                "text" : f"[SYSTEM] Message includes media ({media.mime})",
                            }
                        )
                
                # If message is only text then simplify structure
                if (
                    ( len(msg["content"])       == 1      ) and
                    ( msg["content"][0]["type"] == "text" )
                ) :
                    msg["content"] = msg["content"][0]["text"]
                
                # INSERT MESSAGE WITH TEXT AND/OR MEDIA
                messages.append(msg)
                
                # PROCESS ASSISTANT MESSAGE TOOL CALLS
                if isinstance( message, AssistantMsg) and message.tool_calls :
                    msg = {
                        "role"       : "assistant",
                        "content"    : "",
                        "tool_calls" : [],
                    }
                    
                    for tc in message.tool_calls :
                        
                        if not isinstance( tc.input, str) :
                            tc.input = write_to_json_string( tc.input, indent = None)
                        
                        msg["tool_calls"].append(
                        {
                            "id"       : tc.id,
                            "type"     : "function",
                            "function" : {
                                "name"      : tc.name,
                                "arguments" : tc.input,
                            },
                        })
                    
                    messages.append(msg)
            
            # -----------------------------------------------------------------------------
            # CASE 2: TOOL RESULTS MESSAGE
            elif(
                isinstance( message, ToolResultsMsg) and
                message.tool_results
            ):
                for tr in message.tool_results :
                    
                    if not isinstance( tr.content, str) :
                        tr.content = write_to_json_string( tr.content, indent = None)
                    
                    messages.append(
                        {
                            "role"         : "tool",
                            "content"      : tr.content,
                            "tool_call_id" : tr.id,
                        }
                    )
        
        return messages
    
    def build_request_params(
        self,
        context : list[Message],
        *,
        load_imgs  : bool = False,
        load_audio : bool = False,
        output_st  : str | type[BaseModel] | None = None,
        max_tokens : int | None = None,
    ) -> tuple[ dict, bool] :
        """
        Build OpenRouter chat completion request parameters \\
        Args:
            context    : Message history to serialize
            load_imgs  : Whether to include user-provided images
            load_audio : Whether to include user-provided audio
            output_st  : Structured output schema (json or BaseModel subclass)
            max_tokens : Optional completion cap passed to the API
        Returns:
            Tuple of request parameters and parse mode flag.
        """
        resp_req_parms = {
            "model"    : self.model,
            "tools"    : self.tools,
            "messages" : self.build_messages(
                context    = context,
                load_imgs  = load_imgs,
                load_audio = load_audio,
            ),
        }
        
        if max_tokens and isinstance( max_tokens, int) and max_tokens > 0 :
            resp_req_parms["max_tokens"] = max_tokens
        
        parse_mode = False
        if output_st :
            if isinstance( output_st, type) and issubclass( output_st, BaseModel) :
                resp_req_parms["response_format"] = output_st
                parse_mode = True
            elif isinstance( output_st, str) and output_st == "json" :
                resp_req_parms["response_format"] = { "type" : "json_object" }
        
        if self.model_fallbacks :
            resp_req_parms["extra_body"] = { "models" : self.model_fallbacks }
        
        return resp_req_parms, parse_mode
    
    def _validate_completion_response(
        self,
        response : Response,
    ) -> None :
        """
        Reject provider errors before SDK parsing, without logging raw response bodies.
        """
        try :
            payload = response.json()
        except ValueError :
            raise RuntimeError(
                f"In {here()}: OpenRouter returned non-JSON completion data "
                f"(HTTP {response.status_code})."
            ) from None
        
        if not isinstance( payload, dict) :
            raise RuntimeError(
                f"In {here()}: OpenRouter returned a non-object completion "
                f"(HTTP {response.status_code})."
            )
        
        error   = payload.get("error")
        choices = payload.get("choices")
        if (
            ( error is None              ) and
            ( isinstance( choices, list) ) and
            ( bool(choices)              )
        ) :
            return
        
        details = {
            "http_status" : response.status_code,
            "request_id"  : response.headers.get("x-request-id"),
            "id"          : payload.get("id"),
            "model"       : self.model,
        }
        
        if isinstance( error, dict) :
            details.update(
                { key : error.get(key) for key in ( "code", "message" ) }
            )
            metadata = error.get("metadata")
            if isinstance( metadata, dict) :
                details["provider_name"] = metadata.get("provider_name")
        
        elif isinstance( error, str) :
            details["message"] = error
        
        # Never include metadata.raw, request payloads, or arbitrary nested fields.
        for key, value in list(details.items()) :
            
            if not isinstance( value, ( str, int, float)) :
                del details[key]
                continue
            
            value = str(value).replace( self.api_key, "<redacted>")
            value = sub( r"(?i)\bBearer\s+\S+", "Bearer <redacted>", value)
            value = sub( r"\bsk-[A-Za-z0-9_-]+", "<redacted>", value)
            details[key] = value[:600]
        
        raise RuntimeError(
            f"In {here()}: OpenRouter returned {
                "an error" if ( error is not None ) else "no completion choices"
            }: {
                write_to_json_string(
                    details, indent = None, redact_data_uris = True,
                )
            }"
        )
    
    def build_audio_input( self, media : MediaObject) -> dict :
        """
        Encode populated audio bytes for either OpenRouter audio endpoint.
        """
        audio_format = {
            "mpeg"  : "mp3",
            "mp4"   : "m4a",
            "x-wav" : "wav",
        }.get( media.extension, media.extension)
        
        return {
            "data"   : b64encode(media.content).decode("utf-8"),
            "format" : audio_format,
        }
    
    def collect_response(
        self,
        response  : ChatCompletion | ParsedChatCompletion,
        context   : list[Message],
        origin    : str,
        output_st : str | type[BaseModel] | None = None,
    ) -> AssistantMsg :
        """
        Convert an OpenRouter response into an AssistantMsg \\
        Args:
            response  : Chat completion response object
            context   : Context messages used for the request
            origin    : Identifier describing who triggered the request
            output_st : Structured output schema, when requested
        Returns:
            Parsed assistant response
        """
        msg = AssistantMsg(
            origin       = origin or here(),
            agent        = self.name,
            api          = self.api,
            model        = response.model,
            instructions = self.prompts_merged,
            tools        = self.tools,
            context      = [
                message.id
                for message in context if message.id is not None
            ],
            usage        = (
                OpenRouterCompletionUsage.model_validate(
                    response.usage.model_dump()
                )
                if response.usage else
                None
            ),
        )
        
        if response.choices and ( choice := response.choices[0] ) :
            
            msg.text   = choice.message.content
            tool_calls = []
            
            for tool_call in choice.message.tool_calls or [] :
                
                arguments = tool_call.function.arguments
                if isinstance( arguments, str) :
                    arguments = load_json_string(arguments)
                
                tool_calls.append(
                    ToolCall(
                        id    = tool_call.id,
                        name  = tool_call.function.name,
                        input = arguments,
                    )
                )
            
            msg.tool_calls = tool_calls
            
            if (
                isinstance( output_st, type)                and
                issubclass( output_st, BaseModel)           and
                isinstance( response, ParsedChatCompletion) and
                ( parsed := choice.message.parsed )         and
                isinstance( parsed, BaseModel)
            ) :
                msg.st_out_bm = parsed.__class__.__name__
                msg.st_output = parsed.model_dump()
            
            msg.finish_reason = choice.finish_reason
            
        return msg
    
    def validate_and_post_process_response(
        self,
        msg : AssistantMsg | None,
    ) -> AssistantMsg | None :
        """
        Validate and post-process an assistant response \\
        Args:
            msg : Response object returned by OpenRouter
        Returns:
            Post-processed response, or None if empty.
        """
        
        if not msg :
            print_sep()
            print("In Agent get_response: No response received.")
            return None
        
        elif msg.is_empty() :
            print_sep()
            print("In Agent get_response: Response received is empty.")
            return None
        
        if msg.text :
            for post_processor_ in self.post_processors :
                msg.text = post_processor_(msg.text)
        
        return msg


class Agent (AgentBase) :
    """
    Sequential OpenRouter chat-completion wrapper
    """
    
    def get_response(
        self,
        context : list[Message],
        *,
        origin     : str | None = None,
        load_imgs  : bool = False,
        load_audio : bool = False,
        output_st  : str | type[BaseModel] | None = None,
        max_tokens : int | None = None,
        debug      : bool = False,
    ) -> AssistantMsg | None :
        """
        Request a response from OpenRouter and post-process outputs
        """
        
        self.validate_get_response_args(
            context    = context,
            load_imgs  = load_imgs,
            load_audio = load_audio,
        )
        self.merge_prompts()
        
        resp_req_parms, parse_mode = self.build_request_params(
            context    = context,
            load_imgs  = load_imgs,
            load_audio = load_audio,
            output_st  = output_st,
            max_tokens = max_tokens,
        )
        
        if debug :
            client_call = (
                "chat.completions.create"
                if not parse_mode else
                "chat.completions.parse"
            )
            self.debug_print( "input", resp_req_parms, client_call)
        
        self.client : OpenAI = OpenAI(
            api_key     = self.api_key,
            base_url    = self.BASE_URL,
            timeout     = 60.0,
            max_retries = 2,
        )
        
        if not parse_mode :
            raw_response = self.client.chat.completions.with_raw_response.create(
                **(resp_req_parms),
            )
        else :
            raw_response = self.client.chat.completions.with_raw_response.parse(
                **(resp_req_parms),
            )
        
        self._validate_completion_response(raw_response.http_response)
        
        if debug :
            self.debug_print( "output", raw_response.http_response.json())
        
        response = cast( ChatCompletion | ParsedChatCompletion, raw_response.parse())
        if not response :
            return None
        
        response_ = self.collect_response(
            response  = response,
            context   = context,
            origin    = origin or here(),
            output_st = output_st,
        )
        
        return self.validate_and_post_process_response(response_)


class AsyncAgent (AgentBase) :
    """
    Async OpenRouter chat-completion wrapper
    """
    
    async def get_response(
        self,
        context : list[Message],
        *,
        origin     : str | None = None,
        load_imgs  : bool = False,
        load_audio : bool = False,
        output_st  : str | type[BaseModel] | None = None,
        max_tokens : int | None = None,
        debug      : bool = False,
    ) -> AssistantMsg | None :
        """
        Request a response from OpenRouter and post-process outputs asynchronously
        """
        
        self.validate_get_response_args(
            context    = context,
            load_imgs  = load_imgs,
            load_audio = load_audio,
        )
        self.merge_prompts()
        
        resp_req_parms, parse_mode = self.build_request_params(
            context    = context,
            load_imgs  = load_imgs,
            load_audio = load_audio,
            output_st  = output_st,
            max_tokens = max_tokens,
        )
        
        if debug :
            client_call = (
                "chat.completions.create"
                if not parse_mode else
                "chat.completions.parse"
            )
            self.debug_print( "input", resp_req_parms, client_call)
        
        self.client : AsyncOpenAI = AsyncOpenAI(
            api_key     = self.api_key,
            base_url    = self.BASE_URL,
            timeout     = 60.0,
            max_retries = 2,
        )
        
        if not parse_mode :
            raw_response = await self.client.chat.completions.with_raw_response.create(
                **(resp_req_parms),
            )
        else :
            raw_response = await self.client.chat.completions.with_raw_response.parse(
                **(resp_req_parms),
            )
        
        self._validate_completion_response(raw_response.http_response)
        
        if debug :
            self.debug_print( "output", raw_response.http_response.json())
        
        response = cast( ChatCompletion | ParsedChatCompletion, raw_response.parse())
        if not response :
            return None
        
        response_ = self.collect_response(
            response  = response,
            context   = context,
            origin    = origin or here(),
            output_st = output_st,
        )
        
        return self.validate_and_post_process_response(response_)


class TranscriptionAgentBase (AgentBase) :
    """
    Shared validation and accounting for OpenRouter speech-to-text agents.
    """
    _stt_models = TTLCache( maxsize = 4, ttl = 3600)
    
    def _prepare_transcription(
        self,
        messages : HumanContentMsg | list[HumanContentMsg],
    ) -> list[HumanContentMsg] :
        
        if self.model_fallbacks :
            raise ValueError(
                f"In {here()}: Transcription does not support fallback models."
            )
        
        if isinstance( messages, HumanContentMsg) :
            messages = [ messages ]
        if not messages :
            raise ValueError(f"In {here()}: No voice notes were provided.")
        
        for message in messages :
            if not (
                ( isinstance( message, HumanContentMsg)     ) and
                ( message.media                             ) and
                ( message.media.mime.startswith("audio/")   ) and
                ( isinstance( message.media.content, bytes) ) and
                ( bool(message.media.content)               )
            ) :
                raise ValueError(
                    f"In {here()}: Each voice note must contain audio bytes."
                )
        
        return messages
    
    def _read_stt_response(
        self,
        response : Response,
        *,
        catalog  : bool = False,
    ) -> dict :
        """
        Validate endpoint responses without including provider payloads in errors.
        """
        
        operation = "STT catalog" if catalog else "transcription"
        error = (
            f"In {here()}: Invalid {operation} response (HTTP {response.status_code})."
        )
        try :
            payload = response.json()
        except ValueError :
            raise RuntimeError(error) from None
        
        if (
            ( not response.is_success          ) or
            ( not isinstance( payload, dict)   ) or
            ( payload.get("error") is not None )
        ) :
            raise RuntimeError(error)
        
        if catalog :
            models = payload.get("data")
            
            if not (
                ( isinstance( models, list) ) and
                ( all(
                    ( isinstance( model, dict)          ) and
                    ( isinstance( model.get("id"), str) )
                    for model in models
                ) )
            ) :
                raise RuntimeError(error)
            
            self._stt_models[self.BASE_URL] = { model["id"] for model in models }
        
        else :
            if not isinstance( payload.get("text"), str) :
                raise RuntimeError(error)
            
            usage = payload.get("usage")
            if usage is not None :
                if not isinstance( usage, dict) :
                    raise RuntimeError(error)
                for key in (
                    "input_tokens", "output_tokens", "total_tokens", "seconds", "cost",
                ) :
                    value = usage.get(key)
                    if (
                        ( value is not None ) and
                        (
                            ( not isinstance( value, ( int, float)) ) or
                            ( value < 0                             )
                        )
                    ) :
                        raise RuntimeError(error)
        
        return payload
    
    def _collect_transcription(
        self,
        responses : list[dict],
        messages  : list[HumanContentMsg],
        origin    : str,
    ) -> AssistantMsg :
        
        text = "\n\n".join(
            response["text"].strip()
            for response in responses if response["text"].strip()
        )
        for post_processor in self.post_processors :
            if text :
                text = post_processor(text)
        
        # Preserve original STT accounting; duration-priced models report no token counts.
        usages = [ response.get("usage") or {} for response in responses ]
        usage_ = None
        if any(usages) :
            prompt_tokens     = sum( item.get("input_tokens")  or 0 for item in usages )
            completion_tokens = sum( item.get("output_tokens") or 0 for item in usages )
            totals = {
                key : (
                    sum( item[key] for item in usages )
                    if all( item.get(key) is not None for item in usages ) else
                    None
                )
                for key in ( "cost", "seconds" )
            }
            usage_ = OpenRouterCompletionUsage(
                prompt_tokens     = prompt_tokens,
                completion_tokens = completion_tokens,
                total_tokens      = sum(
                    item.get("total_tokens")
                    if item.get("total_tokens") is not None else
                    (
                        ( item.get("input_tokens")  or 0 ) +
                        ( item.get("output_tokens") or 0 )
                    )
                    for item in usages
                ),
                transcription_usage = usages,
                **(totals),
            )
        
        return AssistantMsg(
            text    = text or None,
            origin  = origin,
            agent   = self.name,
            api     = self.api,
            model   = self.model,
            context = [ message.id for message in messages if message.id is not None ],
            usage   = usage_,
        )


class TranscriptionAgent (TranscriptionAgentBase) :
    """
    Transcribe voice notes through OpenRouter's dedicated speech-to-text endpoint.
    """
    
    def transcribe(
        self,
        messages : HumanContentMsg | list[HumanContentMsg],
        *,
        origin : str | None = None,
        debug  : bool = False,
    ) -> AssistantMsg :
        """
        Transcribe one voice note or a list in order, joining text with paragraph breaks.
        
        Empty speech still returns an AssistantMsg with usage and no text.
        All inputs and the public STT model are checked before uploading audio.
        An error stops the chain; earlier requests may already have been billed.
        """
        
        messages  = self._prepare_transcription(messages)
        responses = []
        with Client(
            base_url = self.BASE_URL + "/",
            headers  = { "Authorization" : f"Bearer {self.api_key}" },
            timeout  = 60.0,
        ) as client :
            if self.BASE_URL not in self._stt_models :
                self._read_stt_response(
                    response = client.get("audio/transcriptions/models"),
                    catalog  = True,
                )
            if self.model not in self._stt_models[self.BASE_URL] :
                raise ValueError(
                    f"In {here()}: Model '{self.model}' "
                    "not found in the public STT catalog."
                )
            
            for message in messages :
                body = {
                    "model"       : self.model,
                    "input_audio" : self.build_audio_input(message.media),
                }
                if debug :
                    self.debug_print( "input", body, "audio/transcriptions")
                
                payload = self._read_stt_response(
                    client.post( "audio/transcriptions", json = body)
                )
                responses.append(payload)
                if debug :
                    self.debug_print( "output", payload)
        
        return self._collect_transcription(
            responses = responses,
            messages  = messages,
            origin    = origin or here(),
        )


class AsyncTranscriptionAgent (TranscriptionAgentBase) :
    """
    Async counterpart of TranscriptionAgent, sharing validation and response handling.
    """
    
    async def transcribe(
        self,
        messages : HumanContentMsg | list[HumanContentMsg],
        *,
        origin : str | None = None,
        debug  : bool = False,
    ) -> AssistantMsg :
        """
        Transcribe voice notes sequentially without blocking the event loop.
        
        Returns an AssistantMsg even for empty speech, preserving billed usage.
        An error stops the chain; earlier requests may already have been billed.
        """
        
        messages  = self._prepare_transcription(messages)
        responses = []
        async with AsyncClient(
            base_url = self.BASE_URL + "/",
            headers  = { "Authorization" : f"Bearer {self.api_key}" },
            timeout  = 60.0,
        ) as client :
            if self.BASE_URL not in self._stt_models :
                self._read_stt_response(
                    response = await client.get("audio/transcriptions/models"),
                    catalog  = True,
                )
            if self.model not in self._stt_models[self.BASE_URL] :
                raise ValueError(
                    f"In {here()}: Model '{self.model}' "
                    "not found in the public STT catalog."
                )
            
            for message in messages :
                body = {
                    "model"       : self.model,
                    "input_audio" : self.build_audio_input(message.media),
                }
                if debug :
                    self.debug_print( "input", body, "audio/transcriptions")
                
                payload = self._read_stt_response(
                    await client.post( "audio/transcriptions", json = body)
                )
                responses.append(payload)
                if debug :
                    self.debug_print( "output", payload)
        
        return self._collect_transcription(
            responses = responses,
            messages  = messages,
            origin    = origin or here(),
        )
