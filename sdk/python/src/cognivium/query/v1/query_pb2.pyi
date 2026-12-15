from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class StreamPagesRequest(_message.Message):
    __slots__ = ("query_json", "page_rows", "execution")
    class Execution(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        EXECUTION_UNSPECIFIED: _ClassVar[StreamPagesRequest.Execution]
        MATERIALIZED: _ClassVar[StreamPagesRequest.Execution]
        STREAMING: _ClassVar[StreamPagesRequest.Execution]
        AUTO: _ClassVar[StreamPagesRequest.Execution]
    EXECUTION_UNSPECIFIED: StreamPagesRequest.Execution
    MATERIALIZED: StreamPagesRequest.Execution
    STREAMING: StreamPagesRequest.Execution
    AUTO: StreamPagesRequest.Execution
    QUERY_JSON_FIELD_NUMBER: _ClassVar[int]
    PAGE_ROWS_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_FIELD_NUMBER: _ClassVar[int]
    query_json: bytes
    page_rows: int
    execution: StreamPagesRequest.Execution
    def __init__(self, query_json: _Optional[bytes] = ..., page_rows: _Optional[int] = ..., execution: _Optional[_Union[StreamPagesRequest.Execution, str]] = ...) -> None: ...

class QueryPage(_message.Message):
    __slots__ = ("page_json",)
    PAGE_JSON_FIELD_NUMBER: _ClassVar[int]
    page_json: bytes
    def __init__(self, page_json: _Optional[bytes] = ...) -> None: ...
