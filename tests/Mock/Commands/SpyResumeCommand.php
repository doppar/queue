<?php

namespace Doppar\Queue\Tests\Mock\Commands;

use Doppar\Queue\Commands\QueueResumeCommand;

class SpyResumeCommand extends QueueResumeCommand
{
    use SpiesOnConsole;
}
