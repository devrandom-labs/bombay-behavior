struct OrdinaryDirect;

#[behavior::behavior(addr = behavior::MailAddr, message = u8)]
impl OrdinaryDirect {
    fn receive(&mut self, _: behavior::MailAddr, _: u8) -> behavior::BehaviorActed<Self> {
        Ok(behavior::Actions::cont())
    }
}
