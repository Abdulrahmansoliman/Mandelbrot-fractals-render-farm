from enum import Enum
from typing import Literal

from pydantic import BaseModel, Field, JsonValue


class MessageType(str, Enum):
    RequestVote = "RequestVote"
    RequestVoteResult = "RequestVoteResult"
    AppendEntries = "AppendEntries"
    AppendEntriesResult = "AppendEntriesResult"


class RequestVoteMessage(BaseModel):
    message_type: Literal[MessageType.RequestVote] = MessageType.RequestVote
    node_id: str
    current_term: int = Field(ge=0)
    log_length: int = Field(ge=0)
    last_term: int = Field(ge=0)


class RequestVoteResultMessage(BaseModel):
    message_type: Literal[MessageType.RequestVoteResult] = MessageType.RequestVoteResult
    node_id: str
    current_term: int = Field(ge=0)
    vote_granted: bool


class BroadcastRequest(BaseModel):
    msg: JsonValue


class LogEntry(BaseModel):
    msg: JsonValue
    term: int = Field(ge=0)


class AppendEntriesMessage(BaseModel):
    message_type: Literal[MessageType.AppendEntries] = MessageType.AppendEntries
    node_id: str
    current_term: int = Field(ge=0)
    prefix_length: int = Field(ge=0)
    prefix_term: int = Field(ge=0)
    leader_commit: int = Field(ge=0)
    suffix: list[LogEntry]


class AppendEntriesResultMessage(BaseModel):
    message_type: Literal[MessageType.AppendEntriesResult] = MessageType.AppendEntriesResult
    node_id: str
    current_term: int = Field(ge=0)
    ack: int = Field(ge=0)
    success: bool
    prefix_length: int = Field(ge=0)
    conflict_term: int | None = Field(default=None, ge=0)
    conflict_index: int | None = Field(default=None, ge=0)
