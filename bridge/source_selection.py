"""Comparable measurements for sources that already passed transport admission."""
import math
import time

import audio_policy


def finite(value, minimum=0):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= minimum)


def measure(source, proof, *, admitted=False, compatible=False, runtime=None,
            original=None, alternatives=(), prefer_english=False, cold_start=None,
            failures=0, minimum_checks=2, now=None):
    """Never substitutes for identity, cache, media or client-path qualification."""
    if not admitted or not compatible or not isinstance(source, dict) or not isinstance(proof, dict):
        return None
    now = time.time() if now is None else now
    if (not finite(proof.get("checked")) or not finite(proof.get("expires"))
            or proof["checked"] > now + 5 or proof["expires"] <= max(now, proof["checked"])
            or type(minimum_checks) is not int or minimum_checks not in (1, 2)
            or type(proof.get("checks")) is not int or not minimum_checks <= proof["checks"] <= 2
            or not finite(proof.get("startup"))):
        return None
    quality = source.get("qualityTier", 0)
    if type(quality) is not int or not 0 <= quality <= 2:
        return None
    audio = audio_policy.preference(proof.get("audio"), original, alternatives) if prefer_english else 0
    if audio < 0:
        return None
    if type(failures) is not int or failures < 0:
        return None
    if source.get("kind") == "hls":
        if (proof.get("identity") != source.get("identity")
                or proof.get("fingerprint") != source.get("fingerprint")
                or not isinstance(source.get("identity"), str) or not source["identity"]
                or not isinstance(source.get("fingerprint"), str) or not source["fingerprint"]
                or proof.get("decoded") is not True or not finite(proof.get("headroom"), 1)):
            return None
        headroom = proof["headroom"]
        if cold_start is None:
            resolve = proof.get("coldResolveSeconds", proof.get("resolveSeconds"))
            manifest = proof.get("manifestSeconds")
            if not finite(resolve) or not finite(manifest):
                return None
            cold_start = resolve + manifest + proof["startup"]
        key = source["identity"] + ":" + proof["fingerprint"] + ":" + str(proof.get("site", ""))
    else:
        if (proof.get("revision") != source.get("revision")
                or not isinstance(source.get("revision"), str) or not source["revision"]):
            return None
        if proof.get("fullCache") is True:
            headroom = 1e12
        else:
            length = source.get("length")
            if (not finite(length, 1) or not finite(runtime, .001)
                    or not finite(proof.get("speed"), .000001)):
                return None
            headroom = proof["speed"] * 1048576 * runtime / length
            if headroom < 1:
                return None
        if cold_start is None:
            cold_start = proof["startup"]
        key = source["revision"]
    if not finite(cold_start) or not finite(headroom, 1):
        return None
    return {"key": key, "audioRank": audio, "qualityTier": quality,
            "startupSeconds": cold_start, "headroom": headroom, "checks": proof["checks"],
            "failures": failures}


def rank(measurement):
    """Among admitted peers, fast startup wins; sub-second ties favor headroom."""
    return (measurement["audioRank"], -measurement["qualityTier"], -measurement["failures"],
            -math.floor(measurement["startupSeconds"]), measurement["headroom"],
            -measurement["startupSeconds"], measurement["checks"], measurement["key"])


def better(challenger, incumbent):
    return challenger is not None and (incumbent is None or rank(challenger) > rank(incumbent))


def combine(measurements):
    """A complete season is only as good as its slowest/least-qualified episode."""
    if not measurements or any(item is None for item in measurements):
        return None
    return {"key": "|".join(sorted(item["key"] for item in measurements)),
            "audioRank": min(item["audioRank"] for item in measurements),
            "qualityTier": max(item["qualityTier"] for item in measurements),
            "failures": max(item["failures"] for item in measurements),
            "startupSeconds": max(item["startupSeconds"] for item in measurements),
            "headroom": min(item["headroom"] for item in measurements),
            "checks": min(item["checks"] for item in measurements)}
