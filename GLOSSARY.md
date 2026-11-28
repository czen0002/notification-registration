# Notification Registration

Accepts mobile push notification registration requests and emits registration events for downstream notification delivery systems.

## Language

**User**:
A person who can receive push notifications across one or more **Device**s.
_Avoid_: Account, Customer, Client

**Device**:
A mobile app installation on a handset, identified by a resettable client-supplied identifier (such as iOS IDFV or Android App Set ID) rather than a permanent hardware identifier.
_Avoid_: Vendor ID, IDFV, Handset, Hardware ID

**Platform**:
The mobile operating system of a **Device**, either `IOS` or `ANDROID`.
_Avoid_: OS, Push Provider, Channel

**Push Token**:
A platform-issued routing token used by downstream systems to deliver push notifications to a **Device**.
_Avoid_: Device Token, Registration Token, APNs Token, FCM Token

**Device Registration**:
The binding of a **User**, a **Device**, its **Platform**, and its current **Push Token**. Submitting a **Device Registration** creates the binding or updates the existing one for that **Device**.
_Avoid_: Subscription, Endpoint, Token Binding

**DeviceRegistered**:
The domain event emitted whenever a **Device Registration** is accepted, informing downstream systems of the latest **User**, **Platform**, and **Push Token** for a **Device**.
_Avoid_: TokenCreated, RegistrationUpdated, PushTokenEvent
