function __dusha_acp_say --argument-names id result
    jq -nc --argjson id "$id" --argjson result "$result" '{jsonrpc: "2.0", id: $id, result: $result}'
end

function __dusha_acp_fail --argument-names id code message
    jq -nc --argjson id "$id" --argjson code "$code" --arg message "$message" \
        '{jsonrpc: "2.0", id: $id, error: {code: $code, message: $message}}'
end

function __dusha_acp_get --argument-names path
    curl -sSf -H @$__dusha_acp_header "$__dusha_acp_url$path"
end

function __dusha_acp_post --argument-names path
    curl -sS -H @$__dusha_acp_header -H 'Content-Type: application/json' --data-binary @- \
        -w '\n%{http_code}' "$__dusha_acp_url$path" 2>&1 | read -lz res
    set -l code (string match -r '\d+$' -- $res)
    set -l body (string replace -r '\n?\d*$' '' -- $res | string collect)
    if test "$code" != 200
        jq -nc --arg body "$body" '{error: ($body | try (fromjson | .detail) catch $body)}'
        return 1
    end
    printf '%s\n' $body
end

function __dusha_acp_text --argument-names source
    jq -c --arg source "$source" '{
        text: ([.params.prompt[]? | select(.type == "text") | .text] | join("\n")),
        images: [.params.prompt[]? | select(.type == "image") | {mime_type: .mimeType, data: .data}],
        source: $source
    }'
end

function __dusha_acp_command --argument-names sid text
    jq -nc --arg text "$text" '{text: $text, source: "acp"}' | __dusha_acp_post /channels/$sid/send
end

function __dusha_acp_prompt --argument-names id sid line
    set -l source acp-(random)-(date +%s%N)
    set -l res (printf '%s\n' $line | __dusha_acp_text $source | __dusha_acp_post /channels/$sid/send | string collect)
    set -l failure (printf '%s\n' $res | jq -r '.error // empty' 2>/dev/null)
    if test -n "$failure"
        __dusha_acp_fail $id -32603 "$failure"
        return
    end
    set -l reply (printf '%s\n' $res | jq -r '.reply // empty' | string collect)
    if test -n "$reply"
        jq -nc --arg sid "$sid" --arg text "$reply" \
            '{jsonrpc: "2.0", method: "session/update", params: {sessionId: $sid, update: {sessionUpdate: "agent_message_chunk", content: {type: "text", text: $text}}}}'
        __dusha_acp_say $id '{"stopReason":"end_turn"}'
        return
    end
    bash -c 'coproc SSE { exec curl -sSfN --max-time 3600 -H "@$__dusha_acp_header" "$__dusha_acp_url/events?channel_id=$0&history=200" 2>/dev/null; }; jq "$@" <&"${SSE[0]}"; kill "$SSE_PID" 2>/dev/null' \
        $sid -nRc --unbuffered --argjson rid "$id" --arg sid "$sid" --arg src "$source" '
            def upd($u): {jsonrpc: "2.0", method: "session/update", params: {sessionId: $sid, update: $u}};
            def stop: if . as $s | ["end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"] | index($s) then . else "end_turn" end;
            label $out
            | foreach ((inputs | select(startswith("data: ")) | .[6:] | fromjson), {event: "eof"}) as $e
                ({armed: false, seen: {}, out: []};
                    if $e.event == "input" and $e.source == $src then {armed: true, seen: {}, out: []}
                    elif $e.event == "eof" then .out = [{jsonrpc: "2.0", id: $rid, error: {code: -32603, message: "the worker connection closed"}}]
                    elif (.armed | not) then .out = []
                    elif $e.event == "chunk" then .out = [upd({sessionUpdate: "agent_message_chunk", content: {type: "text", text: $e.text}})]
                    elif $e.event == "tool" then
                        (.seen[$e.id] != null) as $known
                        | .seen[$e.id] = true
                        | .out = [upd({sessionUpdate: (if $known then "tool_call_update" else "tool_call" end), toolCallId: $e.id}
                            + (if $e.title != "" then {title: $e.title} else {} end)
                            + (if $e.status != "" then {status: $e.status} else {} end))]
                    elif $e.event == "done" then .out = [{jsonrpc: "2.0", id: $rid, result: {stopReason: ($e.stop_reason // "end_turn" | stop)}}]
                    elif $e.event == "error" then .out = [{jsonrpc: "2.0", id: $rid, error: {code: -32603, message: ($e.message // "the turn failed")}}]
                    else .out = [] end;
                    .out[])
            | ., (if has("id") then break $out else empty end)'
end

function __dusha_acp_channel
    if set -q DUSHA_ACP_CHANNEL
        printf '%s\n' $DUSHA_ACP_CHANNEL
        return
    end
    set -l ids (__dusha_acp_get /channels | jq -r '.channels[].channel_id | tostring')
    test (count $ids) -eq 1; and printf '%s\n' $ids[1]
end

function __dusha_acp_replay --argument-names sid
    curl -sSN --max-time 2 -H @$__dusha_acp_header "$__dusha_acp_url/events?channel_id=$sid&history=200" 2>/dev/null |
        jq -nRc --unbuffered --arg sid "$sid" '
            def upd($u): {jsonrpc: "2.0", method: "session/update", params: {sessionId: $sid, update: $u}};
            inputs | select(startswith("data: ")) | .[6:] | fromjson
            | if .event == "input" then upd({sessionUpdate: "user_message_chunk", content: {type: "text", text: .text}})
              elif .event == "chunk" then upd({sessionUpdate: "agent_message_chunk", content: {type: "text", text: .text}})
              else empty end'
end

function dusha-acp --description 'ACP agent over stdio for dusha-acp-worker, set DUSHA_TOKEN, DUSHA_WORKER_URL, DUSHA_ACP_CHANNEL'
    for tool in curl jq
        command -q $tool; or begin
            echo "dusha-acp needs $tool" >&2
            return 1
        end
    end
    set -gx __dusha_acp_url http://127.0.0.1:8768
    set -q DUSHA_WORKER_URL; and set -gx __dusha_acp_url (string trim -r -c / -- $DUSHA_WORKER_URL)
    set -gx __dusha_acp_header (mktemp)
    chmod 600 $__dusha_acp_header
    printf 'X-Companion-Token: %s\n' "$DUSHA_TOKEN" >$__dusha_acp_header
    function __dusha_acp_cleanup --on-event fish_exit
        rm -f $__dusha_acp_header
    end

    set -l fish (status fish-path)
    set -l file (functions --details dusha-acp)
    while read -l line
        test -n "$line"; or continue
        set -l head (printf '%s\n' $line | jq -r '[.method // "", (.id | tojson), (.params.sessionId // "")] | @tsv' 2>/dev/null | string split \t)
        or begin
            __dusha_acp_fail null -32700 'parse error'
            continue
        end
        set -l method $head[1]
        set -l id $head[2]
        set -l sid $head[3]
        test -n "$method"; or continue
        switch $method
            case initialize
                __dusha_acp_say $id '{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"promptCapabilities":{"image":true},"sessionCapabilities":{"list":{}}},"agentInfo":{"name":"dusha-acp-worker","version":"0.1.0"},"authMethods":[]}'
            case session/new
                set -l channel (__dusha_acp_channel)
                or begin
                    __dusha_acp_fail $id -32602 'set DUSHA_ACP_CHANNEL, the worker has no single channel to use'
                    continue
                end
                __dusha_acp_say $id (jq -nc --arg sid "$channel" '{sessionId: $sid, modes: {currentModeId: "build", availableModes: [{id: "build", name: "Build"}, {id: "plan", name: "Plan"}]}}')
            case session/load
                __dusha_acp_replay $sid
                __dusha_acp_say $id '{}'
            case session/list
                set -l rows (__dusha_acp_get /channels | jq -c --arg cwd "$PWD" '[.channels[] | {sessionId: (.channel_id | tostring), cwd: $cwd, title: ("Discord " + (.channel_id | tostring))}]')
                or begin
                    __dusha_acp_fail $id -32603 'the worker is unreachable'
                    continue
                end
                __dusha_acp_say $id (jq -nc --argjson rows "$rows" '{sessions: $rows}')
            case session/prompt
                $fish --no-config -c 'source $argv[1]; __dusha_acp_prompt $argv[2..]' $file $id $sid $line </dev/null &
            case session/cancel
                __dusha_acp_command $sid /stop >/dev/null
            case session/set_mode
                set -l mode (printf '%s\n' $line | jq -r '.params.modeId')
                __dusha_acp_command $sid /$mode >/dev/null
                __dusha_acp_say $id '{}'
            case session/set_config_option
                set -l option (printf '%s\n' $line | jq -r '.params | [.configId, .value] | @tsv' | string split \t)
                test "$option[1]" = model; and __dusha_acp_command $sid "/model $option[2]" >/dev/null
                __dusha_acp_say $id '{"configOptions":[]}'
            case '*'
                test "$id" != null; and __dusha_acp_fail $id -32601 "method not found: $method"
        end
    end
end
