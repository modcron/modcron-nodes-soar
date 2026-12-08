package com.modcron.nodes.soar;

import com.modcron.node.Field;
import com.modcron.node.ServiceType;

/**
 * A SOAR server. It holds only the address: SOAR's secrets belong to one group (webhook), one bot
 * (webhook) or one table (REST key), so each node names its own secret.
 */
@ServiceType(
    id = "soar",
    name = "SOAR",
    description = "A SOAR server, reached through its webhooks and datatable REST keys.",
    icon = "message-circle")
public record SoarService(
    @Field(
            label = "Server address",
            required = true,
            help =
                "The address of the SOAR server, for example https://soar.example.com. Without a"
                    + " path.")
        String url) {}
