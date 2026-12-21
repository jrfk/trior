undefined

def test_cancellation_hidden_before_callback_returns(api):
    def worker(outer, inner):
        def change_scopes():
            outer.cancel()
            inner.shield = True

        api.from_thread.run_sync(change_scopes)
        assert api.from_thread.check_cancelled() is None

    async def main():
        with api.CancelScope() as outer:
            with api.CancelScope() as inner:
                await api.to_thread.run_sync(worker, outer, inner)
            await api.lowlevel.checkpoint()
        assert outer.cancelled_caught

    api.run(main)
