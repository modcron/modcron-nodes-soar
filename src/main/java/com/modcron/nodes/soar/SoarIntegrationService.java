package com.modcron.nodes.soar;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.ServiceType;

/**
 * SOAR's integration API ({@code /api/integrations/v1}) as one service: the SOAR address and the
 * integration key an admin issued in Settings › Modcron in SOAR. The integration nodes (SOAR Bot
 * (integration), SOAR Group, SOAR Action) use it; the older nodes keep the {@code soar} service.
 */
@ServiceType(
    id = "soar-integration",
    name = "SOAR integration",
    description =
        "A SOAR server reached through its integration API, with the integration key an"
            + " admin made in Settings › Modcron in SOAR. Used by SOAR Bot (integration), SOAR"
            + " Group and SOAR Action.",
    icon = "plug-connected")
public record SoarIntegrationService(
    @Field(
            label = "SOAR address",
            required = true,
            help =
                "The address of the SOAR server, for example https://soar.example.com, without a"
                    + " path: the nodes add /api/integrations/v1.")
        String url,
    @Field(
            label = "Integration key",
            kind = FieldKind.SECRET,
            required = true,
            help =
                "The integration key (mck_…) from Settings › Modcron in SOAR. SOAR shows it once:"
                    + " paste it here then. It is sent only to the SOAR address above, as"
                    + " Authorization: Bearer, and never appears in a message, an error or the"
                    + " log.")
        String key) {}
