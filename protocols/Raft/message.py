from enum import Enum
from typing import Literal

from pydantic import BaseModel, Field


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
