proc cluster_get_node_by_id {id node_id} {
    foreach n [get_cluster_nodes $id] {
        if {[dict get $n id] eq $node_id} {
            return $n
        }
    }
    return {}
}

proc cluster_node_pong_recv {id node_id} {
    return [dict get [cluster_get_node_by_id $id $node_id] pong_recv]
}

proc cluster_node_ping_sent {id node_id} {
    return [dict get [cluster_get_node_by_id $id $node_id] ping_sent]
}

proc cluster_reconnect_failure_count {id} {
    expr {
        [count_log_message $id "Unable to connect to Cluster Node"] +
        [count_log_message $id "Connection with Node .* failed:"]
    }
}

proc cluster_node_ports {id} {
    set addr [dict get [cluster_get_myself $id] addr]
    if {![regexp {:(\d+)@(\d+)} $addr -> client_port bus_port]} {
        error "Failed to parse client and bus ports from '$addr'"
    }
    return [list $client_port $bus_port]
}

proc cluster_node_client_port {id} {
    lindex [cluster_node_ports $id] 0
}

proc cluster_node_bus_port {id} {
    lindex [cluster_node_ports $id] 1
}

proc cluster_get_link_to_peer {this_instance_id peer_nodename} {
    foreach l [R $this_instance_id cluster links] {
        if {[dict get $l node] eq $peer_nodename &&
            [dict get $l direction] eq "to"} {
            return $l
        }
    }
    return {}
}

proc cluster_get_link_from_peer {this_instance_id peer_nodename} {
    foreach l [R $this_instance_id cluster links] {
        if {[dict get $l node] eq $peer_nodename &&
            [dict get $l direction] eq "from"} {
            return $l
        }
    }
    return {}
}

proc cluster_outbound_link_create_time {this_instance_id peer_nodename} {
    set link [cluster_get_link_to_peer $this_instance_id $peer_nodename]
    if {$link eq {}} {
        return -1
    }
    return [dict get $link create-time]
}

proc cluster_wait_for_reconnect_failures {id baseline extra_failures} {
    wait_for_condition 200 50 {
        [cluster_reconnect_failure_count $id] >= $baseline + $extra_failures
    } else {
        fail "Reconnect failures did not advance from $baseline by $extra_failures"
    }
}

proc cluster_log_time_milliseconds {line} {
    if {![regexp {^[0-9]+:[A-Z] ([0-9]+) ([A-Za-z]+) ([0-9]+) ([0-9]+):([0-9]+):([0-9]+)\.([0-9]+)} \
        $line -> day month year hour minute second milliseconds]} {
        error "Failed to parse timestamp from log line '$line'"
    }

    scan $milliseconds %d milliseconds
    expr {[clock scan "$day $month $year $hour:$minute:$second"] * 1000 + $milliseconds}
}

proc cluster_assert_log_messages_spaced {id patterns from_line count min_elapsed} {
    lassign [wait_for_log_messages $id $patterns $from_line 200 50] first line
    set first_time [cluster_log_time_milliseconds $first]
    set last $first

    for {set i 1} {$i < $count} {incr i} {
        lassign [wait_for_log_messages $id $patterns $line 200 50] last line
    }

    set elapsed [expr {[cluster_log_time_milliseconds $last] - $first_time}]
    assert {$elapsed >= $min_elapsed}
    return $line
}

proc reconnect_backoff_accept_and_close {sock addr port} {
    close $sock
}

proc start_accept_close_server {host port} {
    set retries 100
    while {[incr retries -1] >= 0} {
        if {![catch {
            socket -server reconnect_backoff_accept_and_close -myaddr $host $port
        } acceptor]} {
            return $acceptor
        }
        after 50
    }
    error "Failed to bind temporary accept-and-close server on $host:$port"
}

start_cluster 2 0 {tags {external:skip cluster}} {
    set observer_id 0
    set target_id 1
    set observer [Rn $observer_id]

    test "Failed outbound reconnects are throttled" {
        $observer CONFIG SET loglevel debug

        set failure_logline [count_log_lines $observer_id]
        kill_server [get_srv -$target_id]

        cluster_assert_log_messages_spaced $observer_id {
            "*Unable to connect to Cluster Node*"
            "*Connection with Node * failed:*"
        } $failure_logline 3 1300
    }
}

start_cluster 2 0 {tags {tls:skip external:skip cluster}} {
    set observer_id 0
    set target_id 1
    set observer [Rn $observer_id]
    set target_name [dict get [cluster_get_myself $target_id] id]
    set target_host [srv -$target_id host]
    set target_bus_port [cluster_node_bus_port $target_id]

    test "Connect success followed by EOF is throttled" {
        $observer CONFIG SET loglevel debug

        set connect_logline [count_log_lines $observer_id]
        kill_server [get_srv -$target_id]
        set acceptor [start_accept_close_server $target_host $target_bus_port]

        if {[catch {
            cluster_assert_log_messages_spaced $observer_id \
                [list "*Connecting with Node $target_name*"] \
                $connect_logline 3 1300
        } err opts]} {
            catch {close $acceptor}
            return -options $opts $err
        }

        close $acceptor
    }
}

start_cluster 2 0 {tags {external:skip cluster}} {
    set observer_id 0
    set target_id 1
    set observer [Rn $observer_id]
    set observer_name [dict get [cluster_get_myself $observer_id] id]
    set target_name [dict get [cluster_get_myself $target_id] id]
    set target_host [srv -$target_id host]
    set target_client_port [cluster_node_client_port $target_id]
    set target_bus_port [cluster_node_bus_port $target_id]

    test "Outbound traffic clears reconnect backoff" {
        $observer CONFIG SET loglevel debug
        $observer CONFIG SET cluster-node-timeout 12000

        set baseline_failures [cluster_reconnect_failure_count $observer_id]
        kill_server [get_srv -$target_id]

        cluster_wait_for_reconnect_failures $observer_id $baseline_failures 4

        set previous_pong_recv [cluster_node_pong_recv $observer_id $target_name]
        restart_server -$target_id 1 0

        wait_for_condition 120 50 {
            [cluster_node_pong_recv $observer_id $target_name] > $previous_pong_recv
        } else {
            fail "Observer did not receive an outbound PONG after target restart"
        }

        set previous_link_create_time [cluster_outbound_link_create_time $observer_id $target_name]
        assert {$previous_link_create_time >= 0}

        [Rn $target_id] DEBUG CLUSTERLINK KILL FROM $observer_name

        wait_for_condition 40 50 {
            [cluster_outbound_link_create_time $observer_id $target_name] > $previous_link_create_time
        } else {
            fail "Observer did not quickly recreate the outbound link after peer-side EOF with backoff reset"
        }
    } {} {needs:debug}

    test "Inbound traffic clears reconnect backoff" {
        $observer CONFIG SET loglevel debug
        $observer CONFIG SET cluster-node-timeout 12000

        set baseline_failures [cluster_reconnect_failure_count $observer_id]
        kill_server [get_srv -$target_id]

        cluster_wait_for_reconnect_failures $observer_id $baseline_failures 4

        restart_server -$target_id 1 0

        wait_for_condition 50 50 {
            [cluster_get_link_from_peer $observer_id $target_name] ne {} &&
            [cluster_outbound_link_create_time $observer_id $target_name] >= 0
        } else {
            fail "Observer did not quickly recreate the outbound link after inbound traffic reset backoff"
        }
    }

    test "Inbound traffic clears PFAIL state" {
        $observer CONFIG SET cluster-node-timeout 12000

        kill_server [get_srv -$target_id]
        wait_node_marked_pfail $observer_id $target_name

        restart_server -$target_id 1 0

        wait_for_condition 50 50 {
            [cluster_get_link_from_peer $observer_id $target_name] ne {} &&
            ![cluster_has_flag [cluster_get_node_by_id $observer_id $target_name] fail?]
        } else {
            fail "Observer did not clear local PFAIL state after receiving inbound traffic"
        }
    }

    test "Idle outbound EOF still starts failure detection promptly" {
        $observer CONFIG SET cluster-node-timeout 1000
        $observer CONFIG SET cluster-ping-interval 60000

        wait_for_condition 100 50 {
            [cluster_node_ping_sent $observer_id $target_name] == 0 &&
            [cluster_outbound_link_create_time $observer_id $target_name] >= 0
        } else {
            fail "Observer never reached a stable no-active-ping outbound link state"
        }

        kill_server [get_srv -$target_id]

        wait_for_condition 100 50 {
            [cluster_get_link_to_peer $observer_id $target_name] eq {}
        } else {
            fail "Observer did not observe the outbound link closing after peer shutdown"
        }
        set link_down_at [clock milliseconds]

        wait_for_condition 6 50 {
            [cluster_node_ping_sent $observer_id $target_name] > 0
        } else {
            fail "Observer did not arm failure detection immediately after idle outbound EOF"
        }

        wait_node_marked_pfail $observer_id $target_name
        set elapsed_to_pfail [expr {[clock milliseconds] - $link_down_at}]

        assert {$elapsed_to_pfail < 1400}
    }
}
