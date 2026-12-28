"""Test events with the same shape as the samples in the project brief. People are made up."""

FACEBOOK = "79652b8a-1688-4d0b-ba8f-733c70856de4"
YOUTUBE = "2b5580c2-13e9-4283-8b4d-56401cf31554"
FUNNEL = "custom.cf_am3UgCUhyM5iNDtAPL84enDjUrZx1JsyVZ9uD9TbYwG"


def close_event(lead_id="lead_A1", event_id="ev_1", action="created", status="Potential", when="2026-12-28T15:00:00"):
    return {
        "subscription_id": "whsub_1",
        "event": {
            "id": event_id,
            "date_created": f"{when}.446000",
            "object_type": "lead",
            "object_id": lead_id,
            "lead_id": lead_id,
            "action": action,
            "data": {
                "id": lead_id,
                "display_name": "Ana <Test>",
                "status_label": status,
                "date_created": "2026-12-28T15:00:00.409000+00:00",
                FUNNEL: "YT DE ACADEMY Direct VSL",
            },
        },
    }


def owner(lead_id="lead_A1", email="Ana@Example.com "):
    return {
        "lead_id": lead_id,
        "display_name": "Ana Test",
        "lead_email": email,
        "lead_owner": "Omar Owner",
        "funnel": "YT DE ACADEMY Direct VSL",
        "status_label": "Potential",
    }


def calendly_event(
    invitee="inv-1",
    name="invitee.created",
    email="ana@example.com",
    event_type=YOUTUBE,
    booked="2026-12-28T16:30:00.000000Z",
    start="2026-12-30T17:45:00.000000Z",
    meeting="meet-1",
    utm_source=None,
    old_invitee=None,
    host="emp-1",
):
    return {
        "created_at": booked if name == "invitee.created" else "2026-12-29T10:00:00.000000Z",
        "event": name,
        "payload": {
            "uri": f"https://api.calendly.com/scheduled_events/{meeting}/invitees/{invitee}",
            "email": email,
            "name": "Ana Test",
            "created_at": booked,
            "status": "active" if name == "invitee.created" else "canceled",
            "old_invitee": old_invitee,
            "tracking": {"utm_campaign": None, "utm_source": utm_source, "utm_medium": None},
            "scheduled_event": {
                "uri": f"https://api.calendly.com/scheduled_events/{meeting}",
                "name": "Info Session",
                "event_type": f"https://api.calendly.com/event_types/{event_type}",
                "start_time": start,
                "end_time": start,
                "event_memberships": [
                    {
                        "user": f"https://api.calendly.com/users/{host}",
                        "user_email": f"{host}@example.com",
                        "user_name": f"Host {host}",
                    }
                ],
            },
        },
    }
