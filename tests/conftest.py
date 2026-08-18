import numpy as np
import supervision as sv


def make_detections(
    boxes=((10.0, 20.0, 30.0, 60.0),),
    class_names=("person",),
    class_ids=(1,),
    confidences=(0.9,),
) -> sv.Detections:
    """Build an ``sv.Detections`` the same shape the execution engine passes to a sink."""
    return sv.Detections(
        xyxy=np.array(boxes, dtype=float),
        confidence=np.array(confidences, dtype=float),
        class_id=np.array(class_ids, dtype=int),
        data={"class_name": np.array(class_names)},
    )
